//
// Created by jrsoares on 10/05/26.
//
#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <cxxopts.hpp>

#include <zip/api/api.h>
#include <zip/network/manager.h>
#include <zip/subscriber/log.h>
#include <zip/subscriber/subscriber.h>
#include <zip/util/consts.h>
#include <zip/util/logger.h>
#include <zip/util/switch.h>
#include <zip/util/util.h>

#include "hdr/hdr_histogram.h"
#include "include/zip/pc/api/api.h"
#include "zip/client/client.h"
#include "zip/network/erpc_constants.h"


/** create a logger for this file */
static zip::util::logger logger("pc");

/** signal to stop the server */
static std::atomic<bool> stop = false;
static std::mutex stats_mutex;
static std::atomic<bool> producer_stop = false;
static std::atomic<bool> request_more_data = true;

std::atomic<int> ready = 1;

class timestamp_fifo {
public:
    explicit timestamp_fifo(std::size_t capacity) : buffer_(capacity) {}

    inline void push(uint64_t value) {
        while (true) {
            auto tail = tail_.load(std::memory_order_relaxed);
            auto head = head_.load(std::memory_order_acquire);

            if (tail - head < buffer_.size()) {
                buffer_[tail % buffer_.size()] = value;
                tail_.store(tail + 1, std::memory_order_release);
                return;
            }

            zip::util::relax();
        }
    }

    inline bool try_pop(uint64_t& value) {
        auto head = head_.load(std::memory_order_relaxed);
        if (head == tail_.load(std::memory_order_acquire)) {
            return false;
        }

        value = buffer_[head % buffer_.size()];
        head_.store(head + 1, std::memory_order_release);
        return true;
    }

private:
    std::vector<uint64_t> buffer_;
    alignas(64) std::atomic<std::size_t> head_{0};
    alignas(64) std::atomic<std::size_t> tail_{0};
};
void subscriber_thread(zip::network::manager& manager,
        zip::network::erpc_transport_factory& transport,
        timestamp_fifo& timestamps,
        hdr_histogram *latency,
        subscriber_t sid,
        uint32_t fal,
        std::set<uint16_t> subscriber_cpus,
        std::set<std::string> servers,
        std::string addr,
uint16_t por
        )
{
    transport.set_local_rpc_id_(0);
    transport.set_global_rpc_id_(zip::network::SUBSCRIBER_SERVER_OFFSET);

    auto subscriber = zip::subscriber::subscriber(manager, transport, sid, fal, subscriber_cpus, 1, servers, addr, por);
    auto& iterator = subscriber.iterators().front();

    uint32_t total_received = 0;
    auto start = std::chrono::high_resolution_clock::now();

    // process the messages in sequential order and send a response
    while (!stop.load(std::memory_order_relaxed)) {

        if (auto entry = iterator.next_entry()) {

            if (entry->data_length > 0)
            {
                auto& request = *reinterpret_cast<zip::pc::api::server_request_debug*>(entry->data);
                ZIP_ASSERT(request.request_id == total_received, "Incorrect Sequence Number");
                if (total_received == 0)
                {
                    start = std::chrono::high_resolution_clock::now();
                }
                uint64_t sent_at_ns;
                while (!timestamps.try_pop(sent_at_ns)) {
                    zip::util::relax();
                }

                hdr_record_value_atomic(latency, zip::util::curr_time_in_ns() - sent_at_ns);
                total_received++;

                // the iterator hands over the ownership of the entry's data, so
                // it is no longer freed when the log is destroyed and it has to
                // be released here --- otherwise every delivered entry is leaked
                // and the process grows by `rate * duration * size` bytes
                if (entry->data_length > sizeof(uintptr_t)) {
                    std::free(reinterpret_cast<void*>(entry->data));
                }

                // Signal the producer that we're ready for more data
                //request_more_data.store(true, std::memory_order_release);
                ready.fetch_add(1, std::memory_order_relaxed);
            }

        }

    }

    auto duration = std::chrono::duration<double>(std::chrono::high_resolution_clock::now() - start).count();

    // compute the percentiles before printing anything: each of these scans the
    // whole histogram, so computing them in the middle of the output leaves a
    // partially written line in the stream's buffer for the duration of the scan
    auto p50 = hdr_value_at_percentile(latency, 50.0);
    auto p95 = hdr_value_at_percentile(latency, 95.0);
    auto p99 = hdr_value_at_percentile(latency, 99.0);
    auto p999 = hdr_value_at_percentile(latency, 99.9);

    {
        std::lock_guard<std::mutex> lock(stats_mutex);
        std::cout << "[consumer]: Throughput: " << total_received / duration << " msg/s\n"
                  << "[consumer]: received " << total_received << " entries\n"
                  << "[consumer]: latency metrics \n"
                  << "[consumer]: percentile latencies \n"
                  << "\tp50: " << p50 << "\n"
                  << "\tp95: " << p95 << "\n"
                  << "\tp99: " << p99 << "\n"
                  << "\tp99.9: " << p999 << std::endl;
    }
    producer_stop.store(true);
    ready.store(true);
    ready.notify_all();
}

/**
 * State of a single in-flight append request.
 */
struct inflight_request {

    /** slot where the client stores the response for the request */
    std::atomic<gsn_t> response{std::numeric_limits<gsn_t>::max()};

    /** time at which the request was sent */
    uint64_t sent_at_ns{0};

};

void producer_thread(zip::network::manager& manager,
        zip::network::erpc_transport_factory& transport,
        timestamp_fifo& timestamps,
        hdr_histogram *latency,
        std::string ord,
        client_t cid,
        shard_t sid,
        uint32_t fal,
        double min,
        double max,
        uint16_t ccu,
        std::set<std::string> servers,
        std::string addr,
        uint16_t por,
        int64_t rate,
        uint32_t siz,
        uint32_t out)
{
    transport.set_local_rpc_id_(0);

    auto client = zip::client::client(manager, transport, ord, cid, sid, fal, min, max, ccu, servers, addr, por);

    // allocate buffers for the request
    auto buffers = manager.get_buffers(zip::consts::MAX_OUTSTANDING);

    // one in-flight entry per buffer: a buffer is only reused once the
    // response for the request that used it has been received
    std::vector<inflight_request> inflight(buffers.size());
    uint64_t head = 0, tail = 0; /* the requests in [head, tail) are in flight */

    uint64_t total_sent = 0, total_acked = 0;
    auto length = std::min(siz, zip::consts::MAX_PAYLOAD);

    // record the requests that have been acknowledged and release their
    // buffers, responses are delivered in the order the requests were sent
    auto reap_responses = [&] () {
        while (head != tail) {
            auto& slot = inflight[head % inflight.size()];
            if (slot.response.load(std::memory_order_relaxed) == std::numeric_limits<gsn_t>::max()) break;

            hdr_record_value_atomic(latency, zip::util::curr_time_in_ns() - slot.sent_at_ns);
            total_acked++;
            head++;
        }
    };

    // send a request without waiting for its response, so that the rate at
    // which requests are issued does not depend on the latency of a request
    auto issue_request = [&] () {
        auto& buffer = buffers[tail % buffers.size()];
        auto& slot = inflight[tail % inflight.size()];
        auto& message = buffer->as<zip::api::storage_append>();
        auto& request = *reinterpret_cast<zip::pc::api::server_request_debug*>(message.data);

        message.data_length = length;
        request.request_id = total_sent;

        slot.sent_at_ns = zip::util::curr_time_in_ns();
        timestamps.push(slot.sent_at_ns);
        client.append(*buffer, slot.response);

        tail++;
        total_sent++;
    };

    // the client hand shakes with the ordering and the storage servers on its
    // own thread, and requests appended before that is done only pile up ---
    // starting the schedule here would bill that whole setup to the first
    // window worth of requests
    client.wait_until_ready();

    // how many requests this producer keeps in flight, which cannot exceed the
    // number of buffers as a request holds one until its response arrives
    //
    // a window of one gives a closed loop, where the next request is only
    // issued once the response of the previous one has been received and the
    // issue rate is therefore dictated by the latency of a request; a wider
    // one lets the requests be issued on schedule regardless of when the
    // responses come back
    const uint64_t window = std::min<uint64_t>(out, inflight.size());

    // statistics about how well the requested rate was followed
    const int64_t period = rate > 0 ? 1000000000 / rate : 0;
    uint64_t late = 0, stalled = 0;
    int64_t lag_sum = 0, lag_max = 0;

    auto start = std::chrono::steady_clock::now();

    while (!producer_stop.load(std::memory_order_relaxed) && !stop.load(std::memory_order_relaxed)) {
        // make progress on the responses of the requests already sent
        reap_responses();

        int64_t lag = 0;
        if (rate > 0) {
            // the deadline of a request is an absolute point in time derived
            // from the number of requests already sent, so a slow request does
            // not shift the deadlines of the following ones and any delay is
            // caught up by the requests that come after it
            auto deadline = start + std::chrono::nanoseconds(static_cast<int64_t>(total_sent) * 1000000000 / rate);
            auto now = std::chrono::steady_clock::now();
            if (now < deadline) {
                zip::util::relax();
                continue;
            }

            lag = std::chrono::duration_cast<std::chrono::nanoseconds>(now - deadline).count();
        }

        // if the window is full then the system is not able to keep up with
        // the requested rate and we have to wait for a response
        if (tail - head == window) {
            stalled++;
            zip::util::relax();
            continue;
        }

        lag_sum += lag;
        lag_max = std::max(lag_max, lag);
        if (lag > period) late++;

        issue_request();
    }

    // drain the requests that are still in flight before stopping the client
    auto drain_until = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (head != tail && std::chrono::steady_clock::now() < drain_until) {
        reap_responses();
        zip::util::relax();
    }

    client.stop();

    auto duration = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

    // computed before printing, see the note in the subscriber thread
    auto p50 = hdr_value_at_percentile(latency, 50.0);
    auto p95 = hdr_value_at_percentile(latency, 95.0);
    auto p99 = hdr_value_at_percentile(latency, 99.0);
    auto p999 = hdr_value_at_percentile(latency, 99.9);

    {
        std::lock_guard<std::mutex> lock(stats_mutex);
        std::cout << "[producer]: window: " << window << " request(s) in flight (requested " << out << ", " << inflight.size() << " buffers available)" << std::endl;
        std::cout << "[producer]: Issue rate: " << total_sent / duration << " msg/s (requested " << rate << " msg/s)" << std::endl;
        std::cout << "[producer]: Ack rate: " << total_acked / duration << " msg/s" << std::endl;
        std::cout << "[producer]: sent " << total_sent << ", acked " << total_acked << ", in flight at the end " << (tail - head) << std::endl;
        std::cout << "[producer]: schedule: " << late << " requests sent more than one period late, "
                  << "mean lag " << (total_sent > 0 ? lag_sum / static_cast<int64_t>(total_sent) : 0) << " ns, "
                  << "max lag " << lag_max << " ns, " << stalled << " stalls with a full window" << std::endl;
        std::cout << "[producer]: latency metrics \n"
                  << "[producer]: percentile latencies \n"
                  << "\tp50: " << p50 << "\n"
                  << "\tp95: " << p95 << "\n"
                  << "\tp99: " << p99 << "\n"
                  << "\tp99.9: " << p999 << std::endl;
    }
}
void start_server(cxxopts::ParseResult& options) {
    // get the arguments parsed
    auto addr = options["address"].as<std::string>();
    auto por = options["port"].as<uint16_t>();
    auto num = options["numa"].as<int>();

    // Stub
    auto ccpu = options["client_cpu"].as<uint16_t>();
    auto cid = options["client_id"].as<client_t>();
    auto max_fraction = options["max_fraction"].as<double>();
    auto min_fraction = options["min_fraction"].as<double>();
    auto ord = options["order"].as<std::string>();
    auto sid = options["shard_id"].as<shard_t>();

    auto rate = options["rate"].as<int64_t>();
    auto siz = options["size"].as<uint32_t>();
    auto out = options["outstanding"].as<uint32_t>();

    auto subid = options["subscriber_id"].as<subscriber_t>();
    auto nss = options["subscriber_cpus"].as<std::vector<uint16_t>>();
    auto fal = options["failures"].as<uint32_t>();
    auto srv = options["servers"].as<std::vector<std::string>>();

    // initialize the network manager, server, and the subscriber
    auto manager = zip::network::manager(num);
    auto transport = std::make_unique<zip::network::erpc_transport_factory>(manager, zip::network::SUBSCRIBER_SERVER_OFFSET, addr, por);
    timestamp_fifo timestamps(1 << 20);


    auto servers = std::set(srv.begin(), srv.end());
    auto subscriber_cpus = std::set(nss.begin(), nss.end());
    hdr_histogram *producer_latency, *consumer_latency;
    hdr_init(1, INT64_C(3600000000), 5, &producer_latency);
    hdr_init(1, INT64_C(3600000000), 5, &consumer_latency);

    std::vector<std::thread> threads;

    threads.emplace_back(subscriber_thread, std::ref(manager), std::ref(*transport), std::ref(timestamps), consumer_latency, subid, fal, subscriber_cpus, servers, addr, por);

    // the consumer and the producer loops spin, and so do the subscriber and
    // client loops they share this machine with: left unpinned these two are
    // starved by them as soon as every other CPU is taken
    if (options.count("consumer_cpu") != 0) {
        zip::util::pin_thread(threads.back(), options["consumer_cpu"].as<uint16_t>());
    }

    sleep(10);

    threads.emplace_back(producer_thread, std::ref(manager), std::ref(*transport), std::ref(timestamps), producer_latency,  ord,
        cid, sid, fal, min_fraction, max_fraction, ccpu, servers, addr, por, rate, siz, out);

    if (options.count("producer_cpu") != 0) {
        zip::util::pin_thread(threads.back(), options["producer_cpu"].as<uint16_t>());
    }

    sleep(options["duration"].as<uint32_t>());

    stop.store(true);
    ready.notify_all();
    // join the running threads before exiting
    for (auto& thread: threads) thread.join();

    std::cout << "[producer]: latency metrics " << std::endl;
    hdr_percentiles_print(producer_latency, stdout, 5, 1, CLASSIC);
    std::cout << "[producer]: percentile latencies " << std::endl
              << "\tp50: " << hdr_value_at_percentile(producer_latency, 50.0) << std::endl
              << "\tp95: " << hdr_value_at_percentile(producer_latency, 95.0) << std::endl
              << "\tp99: " << hdr_value_at_percentile(producer_latency, 99.0) << std::endl
              << "\tp99.9: " << hdr_value_at_percentile(producer_latency, 99.9) << std::endl;
}

/**
 * Entrypoint for the server.
 */
int main(int argc, char* argv[]) {
    // create and parse options for the server
    cxxopts::Options options("server", "A server for SMR based on Ziplog.\n");
    options.set_width(std::numeric_limits<size_t>::max());
    options.add_options("Network")
        ("address","IP address to use", cxxopts::value<std::string>()->default_value("127.0.0.1"))
        ("numa", "NUMA node to use for memory allocation.", cxxopts::value<int>()->default_value("-1"))
        ("port", "RDMA device port to use.", cxxopts::value<uint16_t>()->default_value(std::to_string(zip::consts::DEFAULT_DEVICE_PORT)))
    ;
    options.add_options("Server")
        ("consumer_cpu", "CPU for running the consumer loop, left unpinned if not given.", cxxopts::value<uint16_t>())
        ("duration", "Time to run the experiment for in seconds.", cxxopts::value<uint32_t>()->default_value("10"))
        ("outstanding", "Number of requests kept in flight, capped by the number of buffers. One gives a closed loop, where each request waits for the response of the previous one.", cxxopts::value<uint32_t>()->default_value(std::to_string(zip::consts::MAX_OUTSTANDING)))
        ("producer_cpu", "CPU for running the producer loop, left unpinned if not given.", cxxopts::value<uint16_t>())
        ("rate", "Requests per second issued by the stub", cxxopts::value<int64_t>()->default_value("50000"))
        ("size", "Size of the payload in bytes.", cxxopts::value<uint32_t>()->default_value("1024"))
    ;
    options.add_options("Stub")
        ("client_cpu", "CPU for running the client.", cxxopts::value<uint16_t>())
        ("client_id", "ID of the client.", cxxopts::value<client_t>())
        ("max_fraction", "Minimum fraction of used slots to trigger decrease.", cxxopts::value<double>()->default_value("0.99"))
        ("min_fraction", "Maximum fraction of used slots to trigger increase.", cxxopts::value<double>()->default_value("0.95"))
        ("order", "Address of the ordering server.", cxxopts::value<std::string>())
        ("shard_id", "ID of the shard for this client.", cxxopts::value<shard_t>())
    ;

    options.add_options("Subscriber")
        ("failures", "Number of failures to tolerate.", cxxopts::value<uint32_t>()->default_value("1"))
        ("servers", "Addresses of the Ziplog storage servers.", cxxopts::value<std::vector<std::string>>())
        ("subscriber_cpus", "CPUs for running subscriber threads.", cxxopts::value<std::vector<uint16_t>>())
        ("subscriber_id", "ID of the subscriber.", cxxopts::value<subscriber_t>())
    ;
    options.add_options()
        ("h,help", "Show help.")
    ;

    try {
        auto result = options.parse(argc, argv);
        if (result.count("help") != 0) {
            std::cout << options.help() << std::endl;
            std::exit(0);
        }
        if (   result.count("subscriber_cpus") == 0
            || result.count("subscriber_id")   == 0
            || result.count("servers")         == 0) {
            std::cerr << options.help() << std::endl;
            std::exit(1);
        }

        // verify that at least one request can be in flight
        if (result["outstanding"].as<uint32_t>() == 0) {
            std::cerr << "Error: at least one request has to be outstanding" << std::endl;
            std::cerr << options.help() << std::endl;
            std::exit(1);
        }

        // setup signal handler to stop the server
        std::signal(SIGINT, [] ([[maybe_unused]] int signal) {
            stop.store(true, std::memory_order_relaxed);
        });

        // start the server
        start_server(result);
    } catch (const cxxopts::exceptions::exception& x) {
        std::cerr << "Error parsing program arguments: " << x.what() << std::endl;
        std::cerr << options.help() << std::endl;
        std::exit(1);
    }

    return 0;
}
