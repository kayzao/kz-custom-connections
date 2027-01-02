#pragma once

#include "connection.hpp"
#include "inbox.hpp"
#include "recovery.hpp"

#include <array>
#include <bitset>
#include <deque>
#include <limits>
#include <set>
#include <span>

namespace transport
{
    /** Peer-level alias for the endpoint's disconnection-reason codes. */
    using Failure = DisconnectReason;

    /** Final failure status and receive-gap information reported when a peer disconnects. */
    struct Disconnection
    {
        Failure failure; ///< Why the peer disconnected; None means a graceful close.
        bool incomplete_receive; ///< True if buffered reliable input could not be completed.
    };

    /** Candidate packet prepared for socket submission, with send-path bookkeeping flags. */
    struct Outbound
    {
        Packet packet; ///< Encoded packet contents before a successful send commits them.
        bool probe = false; ///< Marks a PTO probe for recovery accounting.
        bool carries_proof = false; ///< Marks inclusion of the client's handshake ACK proof.
    };

    // One connection, independent of sockets and wall-clock time.
    class Peer
    {
    public:
        /** Creates a client peer ready to send CONNECT with the given local CID and receive parameters. */
        explicit Peer(Number local, Time now, Parameters parameters = {});

        /** Creates a server peer from a validated CONNECT and records the request for acknowledgment. */
        Peer(Number local, const Packet &connect, Time now, Parameters parameters = {});

        /** Returns the CID used to route incoming packets to this peer. */
        Number local_id() const { return local_id_; }

        /** Returns the destination CID for outgoing packets, or zero before the remote CID is known. */
        Number remote_id() const { return remote_id_; }

        /** Reports whether the connection state allows new application sends. Queue capacity is checked separately. */
        bool can_send() const;

        /**
         * Copies an application message into its channel's send queue.
         * @return True if queued, or false if the local byte or message budget is full.
         * @throws std::length_error If the channel or payload size is invalid.
         * @throws std::logic_error If the connection state disallows new sends.
         */
        bool queue(Channel channel, std::span<const std::uint8_t> payload, Time now);

        /** Starts a whole-connection close. Discards unsent unreliable data and flushes reliable data before CLOSE. */
        void disconnect(Time now);

        /** Stops accepting new sends and starts flushing queued messages before FIN. Input remains open. */
        void finish_sending(Time now);

        /** Consumes the pending input-closed notification, if any. The endpoint drains ready deliveries first. */
        bool take_input_closed();

        /** Records a terminal failure and schedules a CLOSE when the connection can still signal it. */
        void fail(Failure failure, Time now);

        /** Processes a decoded packet already routed to this peer using the supplied receive time. */
        void receive(Packet packet, Time now);

        /** Advances timeouts, loss recovery, and shutdown state. The caller supplies the current time. */
        void tick(Time now);

        /** Builds the next eligible packet without spending credit, consuming its packet number, or changing queues. */
        std::optional<Outbound> prepare(Time now) const;

        /**
         * Commits a prepared packet after successful socket submission.
         * Records packet and message numbers, newly spent credit, ACKs, and recovery state as applicable.
         */
        void submitted(const Outbound &outbound, Time now);

        void enable_send_statistics() { send_statistics_.emplace(); }
        PeerSendStatistics send_statistics(Time now, bool socket_blocked) const;

        /** Returns the next deadline that needs service. While the socket is blocked, considers timers only. */
        std::optional<Time> wakeup(Time now, bool send_blocked) const;

        /** Consumes the pending connection-established notification, if any. */
        bool take_connected();

        // All receive modes share credit return and teardown handling.
        enum class ReceiveMode { Scheduled, Reliable, Unreliable };
        std::optional<Delivery> take_delivery(Time now, ReceiveMode mode = ReceiveMode::Scheduled);
        bool has_ready_delivery() const { return !inbox_.empty(); }

        /** Takes the pending terminal status once, including whether reliable input was left incomplete. */
        std::optional<Disconnection> take_disconnected();

        /** Reports whether shutdown, the drain interval, and pending deliveries and terminal status are complete. */
        bool can_retire(Time now) const;

    private:
        static constexpr unsigned channels = 4; // All four wire channel IDs are allocated.
        static constexpr unsigned reliable_channels = 2; // Reliable channels occupy the first two slots.
        static constexpr std::size_t reliable_sequence_window = 4096; // Maximum outstanding span per reliable channel.
        static constexpr std::size_t ack_budget = 32; // Standalone ACK allowance per ack_only_period.
        static constexpr auto ack_only_period = 5ms; // Rate window for ACK-only packets outside congestion control.
        static constexpr auto credit_update_delay = 5ms; // Coalesce capacity returned by application reads.
        static constexpr auto initial_retry_interval = 1s; // First handshake or close retry wait.
        static constexpr auto maximum_retry_interval = 4s; // Upper bound on handshake and close backoff.
        static constexpr auto retry_backoff_factor = 2; // Double the wait after each retransmission.
        static constexpr auto accept_response_interval = 1s; // Throttle replies to duplicate CONNECT requests.
        static constexpr auto last_number = std::numeric_limits<Number>::max(); // Final representable wire PN or SEQ.
        /** Converts a valid channel to its per-channel array index. */
        static unsigned index(Channel channel) { return static_cast<unsigned>(channel); }

        /** Merges cumulative credit grants by taking the larger byte and message limits independently. */
        static Credit maximum(Credit a, Credit b);

        /** Reports whether both the byte and message limits cover the given usage. */
        static bool covers(Credit limit, Credit used);

        /** Reports whether the packet contains a frame other than an ACK. */
        static bool eliciting(const Packet &packet);

        /** Per-peer handshake lifecycle. */
        enum class Phase
        {
            Connecting,
            Accepting,
            Unconfirmed,
            Established
        };
        // Proof of handshake, used to include an ACK for a CONNECT or CONNECT_ACCEPT packet in a subsequent short packet.
        /** Received handshake packet details needed to construct its ACK later. */
        struct Proof
        {
            Number pn; ///< Packet number to acknowledge.
            Time arrival; ///< Arrival time used to calculate ACK delay.
        };
        /** Application message waiting for packetization on its channel. */
        struct Queued
        {
            Bytes bytes; ///< Payload bytes retained until send commitment.
            Time queued_at; ///< Enqueue time used for queue timeout handling.
        };
        /** Payload and slot usage for one class of outbound messages. */
        struct SendQueueUsage
        {
            std::size_t bytes = 0;
            std::size_t messages = 0;

            // Checks if payload size can fit in given message count limit and byte limit, knowing current message count and bytes
            bool has_room(std::size_t payload_size, std::size_t byte_limit, std::size_t message_limit) const
            {
                return messages < message_limit && payload_size <= byte_limit - bytes;
            }

            void add(std::size_t payload_size)
            {
                bytes += payload_size;
                ++messages;
            }

            void release(std::size_t payload_size)
            {
                bytes -= payload_size;
                --messages;
            }
        };

        /** Reliable message retained until packet acknowledgment, with retry state. */
        struct ReliableSend
        {
            Bytes bytes; ///< Payload retained for retransmission.
            Time committed_at; ///< Time first committed to a successfully sent packet.
            bool retry = false; ///< Whole DATA retry flag.
            Number next_offset = 0; ///< First byte not yet submitted as a fragment.
            std::size_t acknowledged_bytes = 0;
            std::map<Number, std::size_t> fragments; ///< Unacknowledged slices with stable boundaries.
            std::set<Number> retry_fragments; ///< Offsets made eligible by loss detection.
        };
        struct Assembly
        {
            Inbox::SlotId slot;
            Number total;
            std::map<Number, Number> received; ///< Nonoverlapping byte ranges, with exclusive ends.
        };

        struct FinSend
        {
            std::optional<Time> deadline; // Starts after the local reliable flush.
            Time send_at{};
            Duration backoff = initial_retry_interval;
            std::set<Number> sent;
            bool acknowledged = false;
        };

        /** Staged result of packet validation, committed only after all reliable credit checks pass. */
        struct Admission
        {
            Credit total; ///< Proposed cumulative received reliable bytes and messages.
            std::map<MessageId, std::size_t> unique; ///< Full sizes of new messages admitted in this packet.
        };

        /** Handles CONNECT or CONNECT_ACCEPT, validating the handshake state and recording proof as needed. */
        void receive_long(const Packet &packet, Time now);

        /** Validates and admits SHORT frames before updating packet history, processing ACKs, or delivering input. */
        void receive_short(Packet packet, Time now);

        /** Applies the remote receive parameters, starts idle timing, and queues the connected notification. */
        void establish(const Parameters &parameters, Time now);

        /** Reports whether an ACK covers a packet number submitted for the current handshake. */
        bool handshake_ack(std::span<const Ack> acks) const;

        /** Stages credit for new reliable messages in the packet. Fails the peer if the packet violates receive limits. */
        std::optional<Admission> admit(const Packet &packet, Time now);

        /** Applies admitted credit updates and delivers DATA or FRAGMENT frames according to their channels. */
        void deliver_data(Packet &packet, Admission &admission);

        /** Reports whether a reliable message is complete, including one still waiting for an earlier sequence. */
        bool received_message(MessageId id) const;

        /** Reserves space on first arrival, copies a new chunk, and passes completed assemblies to channel delivery. */
        void deliver_fragment(const Fragment &fragment, Number pn, Admission &admission);

        /** Promotes a completed reliable slot to ready immediately or after the ordered sequence gap is filled. */
        void complete_reliable(MessageId id, Inbox::SlotId slot);

        /** Checks that a first FIN declares the exact end of both reliable channels with no pending gaps or assemblies. */
        bool matches_fin(const Fin &fin) const;

        /** Finishes directional shutdown after the local FIN is ACKed and the remote FIN's ACK has been submitted. */
        void complete_fin(Time now);

        /** Offers best-effort DATA to the inbox, discarding stale sequenced messages and arrivals that exceed capacity. */
        void deliver_unreliable(Data &data, Number pn);

        /** Applies ACKs to shutdown, reliable data, recovery, and credit tracking, then checks for newly detected loss. */
        void acknowledge(std::span<const Ack> acks, Time now);

        /** Schedules an ACK of a remote CLOSE and updates terminal state, including simultaneous close and drain. */
        void receive_close(Close close, Number pn, Time now);

        /** Records terminal status, frees unfinished work, and preserves ready deliveries and drain state. */
        void finish(Failure failure, Time now);

        /** Leaves the flush phase and arms the timeout and retry schedule for terminal CLOSE. */
        void start_close(Time now);

        /** Builds an initial or repeated handshake packet when its send conditions are met. */
        std::optional<Outbound> prepare_long(Time now) const;

        std::optional<Time> delivery_deadline() const;
        void update_send_work(MessageId id, const ReliableSend &send);

        enum class ShortKind { TerminalAck, Close, Fin, Probe, Regular, AckOnly };
        struct ShortPlan
        {
            ShortKind kind;
            std::size_t budget = 0; // Space after the header and any handshake proof.
            bool include_credit = false;
        };
        bool needs_proof() const;
        std::optional<ShortPlan> plan_short(Time now) const;
        Outbound prepare_short(Time now, const ShortPlan &plan) const;

        /** Adds the client's handshake ACK when proof is due or the server has yet to confirm it. */
        void append_proof(Outbound &out, Time now) const;

        /** Packs pending ACK ranges within the remaining byte budget, accounting for ACKs already in the packet. */
        void append_acks(Packet &packet, Time now, std::size_t budget) const;

        /** Send progress staged while building a packet, before the socket accepts it. */
        struct StagedData
        {
            Credit credit{};
            std::array<std::size_t, channels> queued{}; ///< Queue entries started by this packet.
            std::array<bool, channels> partial{}; ///< A newly staged message has bytes left for later packets.
            // A whole DATA message and its first fragment both use offset zero.
            std::map<std::pair<MessageId, Number>, std::size_t> selected;
        };
        // Borrows queue or retained storage only until the packet is built.
        struct DataSelection
        {
            MessageId id;
            std::span<const std::uint8_t> payload;
            Number offset = 0;
            Number total = 0; // Only FRAGMENT carries a total message length.

            std::size_t encoded_size() const;
            Frame materialize() const;
        };

        std::optional<DataSelection> next_data(Channel channel, const StagedData &staged,
                                               std::size_t budget, bool retries_only = false) const;
        std::optional<DataSelection> probe_data(Channel channel, const StagedData &staged,
                                                std::size_t budget) const;
        static std::optional<DataSelection> select_fragment(MessageId id, const Bytes &bytes,
                                                            Number offset, std::size_t size, std::size_t budget);
        std::size_t bulk_budget(std::size_t used) const;
        bool has_data(std::size_t budget, std::size_t bulk) const;
        void append_data(Packet &packet, std::size_t &budget, bool probe_retry) const;

        /** Moves the queued message into reliable tracking and charges its full credit on first submission. */
        ReliableSend &begin_reliable(MessageId id, Time now);

        /** Records a submitted fragment, advancing the next unsent chunk or clearing this chunk's retry flag. */
        void commit_fragment(const Fragment &fragment, Time now);

        /** Marks a chunk acknowledged and retires its message once all chunks have been acknowledged. */
        void acknowledge_fragment(FragmentId id);

        /** Releases a completed reliable message from the sender's retained byte and message budgets. */
        void retire_send(MessageId id);

        /** Records a submitted DATA frame, retaining reliable payloads and releasing submitted unreliable payloads. */
        void commit_data(const Data &data, Time now);

        /** Checks sequence availability, staged credit, and reliable send-window space for a new message. */
        bool can_commit(Channel channel, std::size_t bytes, Credit staged, std::uint64_t sequence) const;

        /** Detects packet loss and makes still-outstanding messages, fragments, and credit updates eligible to retry. */
        void schedule_loss(Time now);

        /** Schedules an unacknowledged credit grant for the earliest applicable send time. */
        void schedule_credit(Time now);

        /** Restarts the idle deadline using the smaller of the local and remote timeout values. */
        void refresh_idle(Time now);

        Number local_id_;
        Number remote_id_ = no_connection_id;
        Phase phase_;
        bool server_;
        Parameters local_;
        Parameters remote_{};
        std::uint64_t next_pn_ = 0;

        // Used by client to include ACK for a CONNECT_ACCEPT packet, and by server to include ACK for a CONNECT packet.
        std::optional<Proof> handshake_proof_;
        bool proof_due_ = false;
        std::map<Number, Time> handshake_sent_; // Keep the submission time of each handshake attempt.
        // The time at which the handshake should be completed, used to detect handshake timeouts.
        Time handshake_deadline_;
        // The time at which the next handshake packet should be sent, used for retransmissions and backoff.
        Time handshake_send_at_;
        // Determines when to send the next handshake packet, with exponential backoff.
        Duration handshake_backoff_ = initial_retry_interval;
        Time last_accept_ = Time::min();
        bool accept_due_ = false;
        Time idle_deadline_ = Time::max();
        bool establishment_ping_ = false;
        bool connected_event_ = false;

        ReceiveHistory received_;
        Recovery recovery_;
        std::array<std::deque<Queued>, channels> outgoing_; // Queued messages per channel, including reliable and unreliable.
        std::array<std::uint64_t, channels> sequence_{};
        std::map<MessageId, ReliableSend> reliable_;
        // A partial message can also have lost slices. Keep its sequence here just once.
        std::array<std::set<Number>, reliable_channels> send_work_;
        std::map<MessageId, Assembly> assemblies_; // Full storage is charged on first fragment.
        // Admit at most one window ahead of next_expected_, so live SEQs never alias a slot.
        std::array<std::uint64_t, reliable_channels> next_expected_{};
        std::array<std::optional<Inbox::SlotId>, reliable_sequence_window> ordered_{};
        std::bitset<reliable_sequence_window> unordered_;
        Inbox inbox_;
        std::optional<Number> latest_sequenced_;
        SendQueueUsage reliable_send_usage_; // Queued messages and payloads retained for retransmission.
        std::size_t reliable_pending_bytes_ = 0; // Payload bytes waiting for first submission or a scheduled retry.
        SendQueueUsage unreliable_send_usage_; // Queued messages leave this budget on submission.
        SendQueueUsage total_send_usage() const
        {
            return {reliable_send_usage_.bytes + unreliable_send_usage_.bytes,
                    reliable_send_usage_.messages + unreliable_send_usage_.messages};
        }
        std::optional<PeerSendStatistics> send_statistics_;
        unsigned next_update_ = 0;
        unsigned next_reliable_ = 0;
        bool reliable_turn_ = false; // An update displaced reliable work on the previous send.

        Credit sent_total_{};
        Credit peer_credit_{};
        Credit received_total_{}; // Tracks the total reliable bytes and messages received from the peer, including those still in the inbox.
        Credit local_credit_{}; // Tracks the total reliable bytes and messages available to the peer, including those still in the inbox.
        Credit advertised_credit_{};
        Credit acknowledged_credit_{};
        std::optional<Time> credit_deadline_;
        std::deque<Time> ack_only_sent_;

        std::optional<FinSend> fin_send_; // Tracks the local FIN's send and retry state.
        std::optional<Fin> remote_fin_; // Tracks the remote FIN's receive state, including the exclusive end of both reliable channels.
        std::optional<Proof> fin_ack_; // Tracks the remote FIN's ACK state, including the packet number and arrival time of the first ACK.
        bool fin_ack_submitted_ = false;
        bool input_closed_event_ = false;

        std::optional<Time> flush_deadline_; // Deadline for the local reliable flush to complete, after which FIN can be sent.
        std::optional<Time> close_deadline_; // Deadline for the local CLOSE to be acknowledged, or for the remote CLOSE to be received and acknowledged.
        Time close_send_at_{};
        Duration close_backoff_ = initial_retry_interval;
        std::set<Number> close_sent_;
        Failure close_reason_ = Failure::None;
        std::optional<Time> drain_deadline_;
        std::optional<Proof> close_ack_;
        bool remote_closed_ = false; // Peer has sent CLOSE, full connection shutdown
        bool local_close_acked_ = false; // Peer has ACKed our CLOSE, full connection shutdown
        bool finished_ = false; // Peer has finished shutdown
        std::optional<Disconnection> disconnected_event_;
    };
} // namespace transport
