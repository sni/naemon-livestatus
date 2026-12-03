// Copyright (c) 2025 Naemon team - license: GPL-2.0
// This file is part of the naemon project: https://www.naemon.io
// See LICENSE file in the project root for details.

#include <string.h>
#include <sys/time.h>
#include <sys/socket.h>
#include <sys/eventfd.h>
#include <algorithm>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string_view>
#include <vector>
#include "store.h"

#include "Store.h"
#include "Query.h"
#include "logger.h"
#include "strutil.h"
#include "OutputBuffer.h"

#ifdef EXTERN
#undef EXTERN
#endif
#define EXTERN
#include "tables.h"
#undef EXTERN

extern int g_debug_level;
extern unsigned long g_max_cached_messages;
extern char *qh_socket_path;
extern Store *g_store;

Store::Store()
  : _log_cache(g_max_cached_messages)
  , _table_hosts(false)
  , _table_hostsbygroup(true)
  , _table_services(false, false)
  , _table_servicesbygroup(true, false)
  , _table_servicesbyhostgroup(false, true)
  , _table_downtimes(true)
  , _table_comments(false)
{
    _tables.insert(make_pair("hosts", &_table_hosts));
    _tables.insert(make_pair("hostsbygroup", &_table_hostsbygroup));
    _tables.insert(make_pair("services", &_table_services));
    _tables.insert(make_pair("servicesbygroup", &_table_servicesbygroup));
    _tables.insert(make_pair("servicesbyhostgroup", &_table_servicesbyhostgroup));
    _tables.insert(make_pair("hostgroups", &_table_hostgroups));
    _tables.insert(make_pair("servicegroups", &_table_servicegroups));
    _tables.insert(make_pair("contacts", &_table_contacts));
    _tables.insert(make_pair("commands", &_table_commands));
    _tables.insert(make_pair("downtimes", &_table_downtimes));
    _tables.insert(make_pair("comments", &_table_comments));
    _tables.insert(make_pair("status", &_table_status));
    _tables.insert(make_pair("log", &_table_log));
    _tables.insert(make_pair("statehist", &_table_statehistory));
    _tables.insert(make_pair("timeperiods", &_table_timeperiods));
    _tables.insert(make_pair("contactgroups", &_table_contactgroups));
    _tables.insert(make_pair("columns", &_table_columns));

    g_table_hosts = &_table_hosts;
    g_table_services = &_table_services;
    g_table_servicesbygroup = &_table_servicesbygroup;
    g_table_servicesbyhostgroup = &_table_servicesbyhostgroup;
    g_table_hostgroups = &_table_hostgroups;
    g_table_servicegroups = &_table_servicegroups;
    g_table_contacts = &_table_contacts;
    g_table_commands = &_table_commands;
    g_table_downtimes = &_table_downtimes;
    g_table_comments = &_table_comments;
    g_table_status = &_table_status;
    g_table_timeperiods = &_table_timeperiods;
    g_table_contactgroups = &_table_contactgroups;
    g_table_log = &_table_log;
    g_table_statehistory = &_table_statehistory;
    g_table_columns = &_table_columns;

    for (_tables_t::iterator it = _tables.begin();
            it != _tables.end();
            ++it)
    {
        _table_columns.addTable(it->second);
    }
}

Table *Store::findTable(string name)
{
    _tables_t::iterator it = _tables.find(name);
    if (it == _tables.end())
        return 0;
    else
        return it->second;
}


void Store::registerComment(nebstruct_comment_data *d)
{
    _table_comments.addComment(d);
}

void Store::registerDowntime(nebstruct_downtime_data *d)
{
    _table_downtimes.addDowntime(d);
}

bool Store::answerRequest(InputBuffer *input, OutputBuffer *output, int fd)
{
    output->reset();
    int r = input->readRequest();
    if (r != IB_REQUEST_READ) {
        if (r != IB_END_OF_FILE && r != IB_EMPTY_REQUEST)
            output->setError(RESPONSE_CODE_INCOMPLETE_REQUEST,
                "Client connection terminated while request still incomplete");
        return false;
    }
    string l = input->nextLine();
    const char *line = l.c_str();
    if (g_debug_level > 0)
        logger(LG_INFO, "Query: %s", line);
    if (!strncmp(line, "GET ", 4))
        answerGetRequest(input, output, lstrip((char *)line + 4), fd);
    else if (!strcmp(line, "STREAM"))
        stream(input, output, fd);
    else if (!strcmp(line, "GET"))
        answerGetRequest(input, output, "", fd); // only to get error message
    else if (!strncmp(line, "COMMAND ", 8)) {
        answerCommandRequest(unescape_newlines(lstrip((char *)line + 8)), output);
        output->setDoKeepalive(true);
    }
    else if (!strncmp(line, "LOGROTATE", 9)) {
        logger(LG_INFO, "Forcing logfile rotation");
        rotate_log_file(time(0));
    }
    else {
        logger(LG_INFO, "Invalid request '%s'", line);
        output->setError(RESPONSE_CODE_INVALID_REQUEST, "Invalid request method");
    }
    return output->doKeepalive();
}

namespace {
const char *stream_tables[] = {"status", "hosts", "services", "comments", "downtimes",
                               "hostgroups", "servicegroups", "timeperiods", "contacts"};
typedef map<string, set<void *> > Changes;
mutex stream_mutex;
condition_variable stream_condition;
set<Changes *> subscriptions;
set<function<void()> *> renders;
int render_fd = -1;

// Only the Naemon event loop can safely read mutable core object fields.
int render_rows(int fd, int, void *)
{
    eventfd_t count;
    if (eventfd_read(fd, &count) != 0)
        return 0;
    unique_lock<mutex> lock(stream_mutex);
    auto work = renders;
    lock.unlock();
    for (auto *render : work)
        (*render)();
    lock.lock();
    for (auto *render : work)
        renders.erase(render);
    stream_condition.notify_all();
    return 0;
}

bool on_core_thread(function<void()> render)
{
    unique_lock<mutex> lock(stream_mutex);
    if (render_fd < 0 || eventfd_write(render_fd, 1) != 0)
        return false;
    renders.insert(&render);
    stream_condition.wait(lock, [&render] { return !renders.count(&render); });
    return render_fd >= 0;
}

bool send_frame(int fd, const string &name, OutputBuffer *output)
{
    string header = name + " " + to_string(output->size()) + "\n";
    for (const string_view part : {string_view(header), string_view(output->buffer(), output->size())}) {
        size_t pos = 0;
        while (pos < part.size() && !output->shouldTerminate()) {
            ssize_t n = send(fd, part.data() + pos, part.size() - pos, MSG_NOSIGNAL);
            if (n < 0 && errno == EINTR)
                continue;
            if (n <= 0)
                return false;
            pos += n;
        }
    }
    return !output->shouldTerminate();
}

bool send_table_frames(int fd, InputBuffer *input, OutputBuffer *output, Table *table,
                       const vector<string> &lines, const set<void *> &changes, bool initial)
{
    unsigned index = 0;
    auto next = changes.begin();
    bool more;
    do {
        more = false;
        bool rendered = on_core_thread([&] {
            for (const string &line : lines)
                input->addLine(line);
            input->addLine("OutputFormat: json");
            Query query(input, output, table);
            if (output->hasError())
                return;
            query.start();
            if (initial && (table == g_table_hosts || table == g_table_services)) {
                unsigned count = table == g_table_hosts ? num_objects.hosts : num_objects.services;
                unsigned end = min(index + 256, count);
                while (index < end && output->size() < 1024 * 1024) {
                    void *row = table == g_table_hosts ? static_cast<void *>(host_ary[index]) : service_ary[index];
                    ++index;
                    if (!query.processDataset(row))
                        break;
                }
                more = index < count;
            } else if (!initial && !changes.count(NULL)) {
                for (unsigned n = 0; next != changes.end() && n < 256 && output->size() < 1024 * 1024; ++n)
                    if (!query.processDataset(*next++))
                        break;
                more = next != changes.end();
            } else {
                table->answerQuery(&query);
            }
            if (!output->hasError())
                query.finish();
        });
        string name = table->name();
        if (initial && more)
            name += "+";
        bool sent = rendered && !output->hasError() && send_frame(fd, name, output);
        output->reset();
        if (!sent)
            return false;
    } while (more);
    return true;
}
}

void start_streams()
{
    int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0 || iobroker_register(nagios_iobs, fd, NULL, render_rows) != 0) {
        logger(LG_ERR, "Cannot register stream renderer");
        if (fd >= 0)
            close(fd);
        return;
    }
    render_fd = fd;
}

void stop_streams()
{
    lock_guard<mutex> lock(stream_mutex);
    if (render_fd >= 0)
        iobroker_close(nagios_iobs, render_fd);
    render_fd = -1;
    renders.clear();
    stream_condition.notify_all();
}

void stream_changed(const char *table, void *object)
{
    lock_guard<mutex> lock(stream_mutex);
    for (Changes *changes : subscriptions) {
        (*changes)[table].insert(object);
        host *hst = NULL;
        if (!strcmp(table, "services")) {
            service *svc = static_cast<service *>(object);
            for (objectlist *g = svc->servicegroups_ptr; g; g = g->next)
                (*changes)["servicegroups"].insert(g->object_ptr);
            hst = svc->host_ptr;
            if (hst)
                (*changes)["hosts"].insert(hst);
        } else if (!strcmp(table, "hosts")) {
            hst = static_cast<host *>(object);
        } else if (!strcmp(table, "timeperiods")) {
            for (host *h = host_list; h; h = h->next)
                if (h->check_period_ptr == object || h->notification_period_ptr == object)
                    (*changes)["hosts"].insert(h);
            for (service *s = service_list; s; s = s->next)
                if (s->check_period_ptr == object || s->notification_period_ptr == object)
                    (*changes)["services"].insert(s);
            for (contact *c = contact_list; c; c = c->next)
                if (c->host_notification_period_ptr == object || c->service_notification_period_ptr == object)
                    (*changes)["contacts"].insert(c);
        }
        if (hst)
            for (objectlist *g = hst->hostgroups_ptr; g; g = g->next)
                (*changes)["hostgroups"].insert(g->object_ptr);
    }
    if (!subscriptions.empty())
        stream_condition.notify_all();
}

void stream_annotation_changed(const char *table, const char *host_name, const char *description)
{
    stream_changed(table, NULL);
    if (description) {
        service *svc = find_service(host_name, description);
        if (svc)
            stream_changed("services", svc);
    } else {
        host *hst = find_host(host_name);
        if (hst)
            stream_changed("hosts", hst);
    }
}

void Store::stream(InputBuffer *input, OutputBuffer *output, int fd)
{
    // LQL-style subscription block: 'GET <table>' starts a subscription for
    // the table; Columns:/Filter:/... lines apply to that table.
    map<string, vector<string>> lines;
    const char *current = nullptr;
    while (input->moreLines()) {
        string line = input->nextLine();
        const char *table = NULL;
        if (!line.compare(0, 4, "GET ")) {
            for (const char *name : stream_tables) {
                if (!strcmp(line.c_str() + 4, name)) {
                    table = name;
                    break;
                }
            }
        }
        if (table) {
            current = table;
            lines[table].clear();
            continue; // the GET line is not a query header
        }
        if (current == NULL) {
            output->setError(RESPONSE_CODE_INVALID_HEADER, "stream headers must start with 'GET <table>'");
            return;
        }
        lines[current].push_back(line);
    }
    if (lines.empty()) {
        output->setError(RESPONSE_CODE_INVALID_HEADER, "no tables to stream");
        return;
    }
    // canonical order for the tables that were subscribed
    vector<const char *> subscribed;
    for (const char *name : stream_tables) {
        if (lines.count(name))
            subscribed.push_back(name);
    }
    struct timeval timeout = {5, 0};
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    Changes pending;
    unique_lock<mutex> lock(stream_mutex);
    subscriptions.insert(&pending);
    bool initial = true, connected = true;
    while (connected && !output->shouldTerminate()) {
        Changes batch;
        batch.swap(pending);
        lock.unlock();
        for (const char *name : subscribed) {
            if (!initial && !batch.count(name))
                continue;
            connected = send_table_frames(fd, input, output, findTable(name), lines[name], batch[name], initial);
            if (!connected)
                break;
        }
        if (connected && initial)
            connected = send_frame(fd, "ready", output);
        else if (connected && batch.empty())
            connected = send_frame(fd, "ping", output);
        initial = false;
        lock.lock();
        if (connected && pending.empty())
            stream_condition.wait_for(lock, chrono::seconds(1), [&pending] {
                return !pending.empty() || render_fd < 0;
            });
    }
    subscriptions.erase(&pending);
}

void Store::answerCommandRequest(const char *command, OutputBuffer *output)
{
    int ret, sd;
    char buf[4096];
    sd = nsock_unix(qh_socket_path, NSOCK_TCP | NSOCK_CONNECT);
    if (sd < 0) {
        logger(LG_INFO, "Failed to connect to query socket '%s': %s: %s", qh_socket_path, nsock_strerror(sd), strerror(errno));
        return;
    }
    ret = nsock_printf_nul(sd, "#command run %s", command);
    if (ret < 0) {
        logger(LG_INFO, "failed to submit command by query handler");
    }
    output->reset();
    while(read(sd, buf, 4095) > 0) {
        int code = atoi(buf);
        if(code != 200) {
            logger(LG_INFO, "Unsuccessful command: '%s'", command);
            output->setError(RESPONSE_CODE_INVALID_REQUEST, "%s", rstrip(buf));
        }
    }
    close(sd);
    return;
}


void Store::answerGetRequest(InputBuffer *input, OutputBuffer *output, const char *tablename, int fd)
{
    bool logcacheLocked = false;
    output->reset();

    if (!tablename[0]) {
        output->setError(RESPONSE_CODE_INVALID_REQUEST, "Invalid GET request, missing tablename");
    }
    Table *table = findTable(tablename);
    if (!table) {
        output->setError(RESPONSE_CODE_NOT_FOUND, "Invalid GET request, no such table '%s'", tablename);
    }
    Query query(input, output, table);

    if(table && table->hasLogcache()) {
        g_store->logCache()->lockLogCache();
        // check if client is still connected, we might have waited too long for the lock
        if(!output->isAlive(fd)) {
            output->setError(RESPONSE_CODE_INCOMPLETE_REQUEST, "Client already disconnected");
            g_store->logCache()->unlockLogCache();
            return;
        }

        if(output->shouldTerminate()) {
            output->setError(RESPONSE_CODE_LIMIT_EXCEEDED, "Query canceled, core is shutting down.");
            g_store->logCache()->unlockLogCache();
            return;
        }

        g_store->logCache()->logCachePreChecks();
        logcacheLocked = true;
    }

    if (table && !output->hasError()) {
        if (query.hasNoColumns()) {
            table->addAllColumnsToQuery(&query);
            query.setShowColumnHeaders(true);
        }
        struct timeval before, after;
        gettimeofday(&before, 0);
        query.start();
        table->answerQuery(&query);
        if (!output->hasError()) // crashes on stats queries which result in errors before
            query.finish();
        table->cleanupQuery(&query);
        gettimeofday(&after, 0);
        unsigned long ustime = (after.tv_sec - before.tv_sec) * 1000000 + (after.tv_usec - before.tv_usec);
        if (g_debug_level > 0)
            logger(LG_INFO, "Time to process %s request: %lu us. Size of answer: %zu bytes", tablename, ustime, output->size());
    }

    if(logcacheLocked)
        g_store->logCache()->unlockLogCache();
}
