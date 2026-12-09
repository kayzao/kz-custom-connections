#pragma once

#include "connection.hpp"
#include "inbox.hpp"
#include "recovery.hpp"

#include <array>
#include <bitset>
#include <deque>
#include <limits>

namespace transport
{
    /** Peer-level alias for the endpoint's disconnection-reason codes. */
    using Failure = DisconnectReason;

    /** Final failure status and receive-gap information reported when a peer disconnects. */
    struct Disconnection
    {
        Failure failure; ///< Why the peer disconnected; None means a graceful close.
        bool incomplete_receive; ///< True if reliable ordered input ended with an unresolved sequence gap.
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
        explicit Peer(Number local, Time now, Parameters parameters = {});
        Peer(Number local, const Packet &connect, Time now, Parameters parameters = {});

        Number local_id() const { return local_id_; }
        Number remote_id() const { return remote_id_; }
        bool can_send() const;
        bool queue(Channel channel, std::span<const std::uint8_t> payload, Time now);
        void disconnect(Time now);
        void fail(Failure failure, Time now);

        void receive(Packet packet, Time now);
        void tick(Time now);
        std::optional<Outbound> prepare(Time now) const;
        void submitted(const Outbound &outbound, Time now);
        std::optional<Time> wakeup(Time now, bool send_blocked) const;

        bool take_connected();
        std::optional<Delivery> take_delivery(Time now);
        std::optional<Disconnection> take_disconnected();
        bool can_retire(Time now) const;

    private:
        static constexpr unsigned channels = 4; // All four v0.2 wire channel IDs are allocated.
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
        static unsigned index(Channel channel) { return static_cast<unsigned>(channel); }
        static Credit maximum(Credit a, Credit b);
        static bool covers(Credit limit, Credit used);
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
        /** Reliable message retained until packet acknowledgment, with retry state. */
        struct ReliableSend
        {
            Bytes bytes; ///< Payload retained for retransmission.
            Time committed_at; ///< Time first committed to a successfully sent packet.
            bool retry = false; ///< Set when loss detection makes this message eligible to resend.
        };
        /** Staged result of packet validation, committed only after all reliable credit checks pass. */
        struct Admission
        {
            Credit total; ///< Proposed cumulative received reliable bytes and messages.
            std::array<std::set<Number>, reliable_channels> unique; ///< New SEQs per reliable channel in this packet.
        };

        void receive_long(const Packet &packet, Time now);
        void receive_short(Packet packet, Time now);
        void establish(const Parameters &parameters, Time now);
        bool handshake_ack(std::span<const Ack> acks) const;
        std::optional<Admission> admit(const Packet &packet, Time now);
        void deliver_data(Packet &packet, Admission &admission);
        void deliver_reliable(Data &data, Number pn);
        void deliver_unreliable(Data &data, Number pn);
        void acknowledge(std::span<const Ack> acks, Time now);
        void receive_close(Close close, Number pn, Time now);
        void finish(Failure failure, Time now);
        void start_close(Time now);

        std::optional<Outbound> prepare_long(Time now) const;
        std::optional<Outbound> prepare_short(Time now) const;
        std::optional<Outbound> prepare_probe(Time now) const;
        void append_proof(Outbound &out, Time now) const;
        void append_acks(Packet &packet, Time now, std::size_t budget) const;
        std::optional<Data> next_data(Channel channel, Credit staged, std::size_t budget) const;
        void commit_data(const Data &data, Time now);
        bool can_commit(Channel channel, std::size_t bytes, Credit staged) const;
        void schedule_loss(Time now);
        void schedule_credit(Time now);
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
        std::set<Number> handshake_sent_;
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
        std::array<std::deque<Queued>, channels> outgoing_;
        std::array<std::uint64_t, channels> sequence_{};
        std::map<MessageId, ReliableSend> reliable_;
        // Admit at most one window ahead of next_expected_, so live SEQs never alias a slot.
        std::array<std::uint64_t, reliable_channels> next_expected_{};
        std::array<std::optional<Inbox::SlotId>, reliable_sequence_window> ordered_{};
        std::bitset<reliable_sequence_window> unordered_;
        Inbox inbox_;
        std::optional<Number> latest_sequenced_;
        std::size_t queued_bytes_ = 0;
        std::size_t queued_messages_ = 0;
        unsigned next_channel_ = 0;

        Credit sent_total_{};
        Credit peer_credit_{};
        Credit received_total_{};
        Credit local_credit_{};
        Credit advertised_credit_{};
        Credit acknowledged_credit_{};
        std::optional<Time> credit_deadline_;
        std::deque<Time> ack_only_sent_;

        std::optional<Time> flush_deadline_;
        std::optional<Time> close_deadline_;
        Time close_send_at_{};
        Duration close_backoff_ = initial_retry_interval;
        std::set<Number> close_sent_;
        Failure close_reason_ = Failure::None;
        std::optional<Time> drain_deadline_;
        std::optional<Proof> close_ack_;
        bool remote_closed_ = false;
        bool local_close_acked_ = false;
        bool finished_ = false;
        std::optional<Disconnection> disconnected_event_;
    };
} // namespace transport
