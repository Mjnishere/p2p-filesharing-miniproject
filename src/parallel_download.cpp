#include "p2p/parallel_download.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "p2p/download_state.hpp"
#include "p2p/framing.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/socket.hpp"

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

namespace p2p {

namespace {

// Everything the workers share. One mutex protects all of it.
class Swarm {
public:
    Swarm(DownloadState& state, const std::vector<PeerEndpoint>& sources, const ParallelOptions& opt)
        : state_(state), opt_(opt), start_(Clock::now()) {
        for (std::uint32_t i : state.missing()) queue_.push_back(i);
        needed_ = static_cast<std::uint32_t>(queue_.size());
        const std::size_t n = std::min(opt.max_peers, sources.size());
        initial_.assign(sources.begin(), sources.begin() + static_cast<std::ptrdiff_t>(n));
        spares_.assign(sources.begin() + static_cast<std::ptrdiff_t>(n), sources.end());
        result_.pieces_total = state.meta().piece_count();
        result_.pieces_resumed = state.resumed();
    }

    // Start the workers, wait until the file is complete or every worker
    // has given up, then wait for all threads to exit.
    void run() {
        active_ = static_cast<int>(initial_.size());
        std::vector<std::thread> threads;
        for (const PeerEndpoint& p : initial_) threads.emplace_back([this, p] { worker(p); });
        {
            std::unique_lock<std::mutex> lock(mu_);
            cv_.wait(lock, [this] { return done_ == needed_ || active_ == 0; });
        }
        for (auto& t : threads) t.join();
        result_.seconds = std::chrono::duration<double>(Clock::now() - start_).count();
    }

    bool finished() const { return done_ == needed_; }
    ParallelResult& result() { return result_; }

private:
    // Must hold mu_. Calls on_event (so events are never concurrent).
    void emit_locked(ParallelEvent::Kind kind, std::uint32_t index, const std::string& peer,
                     const std::string& detail = "") {
        if (!opt_.on_event) return;
        ParallelEvent e{kind, index, peer, detail, result_.pieces_resumed + done_, result_.pieces_total, 0};
        const double secs = std::chrono::duration<double>(Clock::now() - start_).count();
        e.bytes_per_second = secs > 0 ? static_cast<double>(result_.bytes_downloaded) / secs : 0;
        try {
            opt_.on_event(e);
        } catch (...) {
        }
    }

    void worker(PeerEndpoint peer) {
        const Metainfo& meta = state_.meta();
        for (;;) {  // one iteration per peer this worker uses
            const std::string label = peer.label();
            {
                std::lock_guard<std::mutex> lock(mu_);
                emit_locked(ParallelEvent::Kind::PeerStarted, 0, label);
            }
            bool holding = false;  // do we hold a piece taken from the queue?
            std::uint32_t index = 0;
            std::string error;
            try {
                Socket conn = tcp_connect(peer.ip, peer.port);
                set_timeouts(conn, opt_.timeout_seconds);
                std::string frame;
                for (;;) {
                    {
                        // [OS] Sleep until there is work or the download is
                        // over. Pieces "in flight" at other workers may still
                        // come back to the queue if their peer fails.
                        std::unique_lock<std::mutex> lock(mu_);
                        cv_.wait(lock, [this] { return !queue_.empty() || finished(); });
                        if (finished()) return;
                        // [DAA] Scheduling: whoever is free takes the next
                        // piece. Fast peers come back sooner and so take
                        // more pieces; slow peers take fewer. No peer is
                        // assigned a fixed share in advance.
                        index = queue_.front();
                        queue_.pop_front();
                        holding = true;
                    }
                    send_message(conn, encode_piece_request({meta.file_id, index}));
                    if (!recv_message(conn, frame)) throw std::runtime_error("peer closed the connection");
                    if (frame.empty() || static_cast<std::uint8_t>(frame[0]) != 0)
                        throw std::runtime_error("peer refused piece " + std::to_string(index) + ": " +
                                                 (frame.empty() ? "" : frame.substr(1)));
                    if (!state_.verify(index, frame.data() + 1, frame.size() - 1)) {
                        std::lock_guard<std::mutex> lock(mu_);
                        ++result_.bad_pieces;
                        emit_locked(ParallelEvent::Kind::BadPiece, index, label);
                        throw std::runtime_error("sent a corrupted copy of piece " + std::to_string(index));
                    }
                    state_.store(index, frame.data() + 1, frame.size() - 1);  // pwrite + bitfield
                    {
                        std::lock_guard<std::mutex> lock(mu_);
                        holding = false;
                        ++done_;
                        ++result_.pieces_downloaded;
                        result_.bytes_downloaded += frame.size() - 1;
                        ++result_.pieces_per_peer[label];
                        emit_locked(ParallelEvent::Kind::PieceDone, index, label);
                    }
                    cv_.notify_all();  // someone may be waiting for "finished"
                }
            } catch (const std::exception& e) {
                error = e.what();
            }

            // This peer is out. Give back its piece and find a replacement.
            {
                std::lock_guard<std::mutex> lock(mu_);
                // [DS] The piece goes back to the FRONT of the queue, so it is
                // retried next (by another peer) instead of last.
                if (holding) queue_.push_front(index);
                result_.failed_peers.push_back(label);
                emit_locked(ParallelEvent::Kind::PeerFailed, holding ? index : 0, label, error);
                if (finished() || spares_.empty()) {
                    --active_;
                    cv_.notify_all();
                    return;
                }
                peer = spares_.front();
                spares_.pop_front();
            }
            cv_.notify_all();  // the returned piece is available to others
        }
    }

    DownloadState& state_;
    const ParallelOptions& opt_;
    const Clock::time_point start_;
    std::vector<PeerEndpoint> initial_;

    // [DS][OS] The shared work queue: a deque of piece indices guarded by
    // one mutex, plus a condition variable so idle workers sleep instead of
    // spinning. Every piece is always in exactly one place: in the queue,
    // held by one worker, or done.
    std::mutex mu_;
    std::condition_variable cv_;
    std::deque<std::uint32_t> queue_;
    std::deque<PeerEndpoint> spares_;
    std::uint32_t needed_ = 0;
    std::uint32_t done_ = 0;
    int active_ = 0;
    ParallelResult result_;
};

}  // namespace

ParallelResult download_parallel(const Metainfo& meta, const std::vector<PeerEndpoint>& sources,
                                 const fs::path& downloads_dir, const ParallelOptions& options) {
    if (options.max_peers == 0) throw std::invalid_argument("max_peers must be at least 1");

    std::mutex resume_mu;  // resume events come from this thread only, but keep the contract
    DownloadState state(meta, downloads_dir, [&](std::uint32_t i, bool ok) {
        if (!options.on_event) return;
        std::lock_guard<std::mutex> lock(resume_mu);
        ParallelEvent e{ok ? ParallelEvent::Kind::ResumeVerified : ParallelEvent::Kind::ResumeCorrupt,
                        i, "", "", 0, meta.piece_count(), 0};
        options.on_event(e);
    });

    Swarm swarm(state, sources, options);
    if (!swarm.finished()) {
        if (sources.empty()) throw std::runtime_error("no peers to download from");
        swarm.run();
    }
    ParallelResult result = std::move(swarm.result());
    if (!swarm.finished()) {
        std::string who;
        for (const auto& p : result.failed_peers) who += (who.empty() ? "" : ", ") + p;
        throw std::runtime_error("download incomplete: every peer failed (" + who +
                                 "). Progress is kept; try again to resume.");
    }
    result.saved_path = state.finish();
    return result;
}

}  // namespace p2p
