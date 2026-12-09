#include "peer.hpp"

#include <algorithm>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string_view>

using namespace transport;

namespace
{
void check(bool ok, std::string_view message)
{
    if (!ok) throw std::runtime_error(std::string(message));
}

Bytes bytes(std::string_view text) { return {text.begin(), text.end()}; }

template<class T> const T *frame(const Packet &packet)
{
    for (const auto &item : packet.frames)
        if (const auto *value = std::get_if<T>(&item)) return value;
    return nullptr;
}

Outbound emit(Peer &peer, Time now)
{
    peer.tick(now);
    auto candidate = peer.prepare(now);
    check(candidate.has_value(), "expected a send candidate");
    peer.submitted(*candidate, now);
    return std::move(*candidate);
}

void deliver(Peer &peer, const Outbound &out, Time now)
{
    const auto packet = decode(encode(out.packet));
    check(packet.has_value(), "sender built an invalid wire packet");
    peer.receive(*packet, now);
}

struct Pair
{
    Time now = Time{} + 1s;
    Peer client{100, now};
    Peer server;

    explicit Pair(Parameters parameters = {}) : server{200, emit(client, now).packet, now, parameters} {}

    void accept()
    {
        deliver(client, emit(server, now), now);
        check(client.take_connected(), "client failed to accept matching reply");
    }

    void establish()
    {
        accept();
        deliver(server, emit(client, now), now);
        check(server.take_connected(), "server did not accept handshake proof");
        const auto ping = emit(server, now);
        check(frame<Ping>(ping.packet), "idle server did not send establishment PING");
        deliver(client, ping, now);
        deliver(server, emit(client, now), now);
        now += 10ms;
    }
};

void wire_format()
{
    const Packet connect{Kind::Connect, 0, 0, 100};
    auto encoded = encode(connect);
    check(encoded.size() == 30 && encoded[0] == 0x80 && encoded[1] == 3, "CONNECT wire layout");
    check(decode(encoded).has_value(), "CONNECT round trip");
    encoded[0] |= 1;
    check(!decode(encoded), "reserved prefix bit accepted");
    check(encode(Packet{Kind::Accept, 100, 0, 200, {}, {Ack{0, {{0, 0}}}}}).size() == 42, "ACCEPT size");
    check(encode(Packet{Kind::Short, 100, 1, 0, {}, {Ack{0, {{0, 0}}}}}).size() == 23, "final ACK size");
    check(!decode(encode(Packet{Kind::Short, 100, 1, 0, {}, {Ack{0, {{4, 5}, {2, 3}}}}})), "adjacent ACK ranges accepted");
    check(!decode(encode(Packet{Kind::Short, 100, 1, 0, {}, {Data{Channel::ReliableOrdered, 0, {}}}})), "empty DATA accepted");
    check(!decode(encode(Packet{Kind::Short, 100, 1})), "empty SHORT accepted");
}

void lost_final_ack()
{
    Pair pair;
    pair.accept();
    const auto lost = emit(pair.client, pair.now);
    check(lost.packet.frames.size() == 1 && frame<Ack>(lost.packet), "final proof was not ACK-only");
    pair.now += 1s;
    const auto retry_accept = emit(pair.server, pair.now);
    check(retry_accept.packet.kind == Kind::Accept && retry_accept.packet.number == 1, "server did not retry ACCEPT");
    deliver(pair.client, retry_accept, pair.now);
    check(!pair.client.take_connected(), "duplicate ACCEPT emitted a second connection event");
    const auto proof = emit(pair.client, pair.now);
    deliver(pair.server, proof, pair.now);
    check(pair.server.take_connected(), "retry failed to establish idle connection");
    const auto reply = emit(pair.server, pair.now);
    check(frame<Ping>(reply.packet) && !frame<Ack>(reply.packet), "ACK-only proof triggered a standalone ACK");
    deliver(pair.client, reply, pair.now);
    deliver(pair.server, emit(pair.client, pair.now), pair.now);
    check(!pair.server.prepare(pair.now), "ACK loop after establishment PING");
}

void invalid_handshake_proofs()
{
    Pair pair;
    auto valid = pair.server.prepare(pair.now)->packet;
    valid.frames = {Ack{0, {{12, 12}}}};
    pair.client.receive(valid, pair.now);
    check(!pair.client.take_connected(), "ACCEPT acknowledging unsent CONNECT established a peer");
    pair.accept();
    Packet early{Kind::Short, 200, 1, 0, {}, {Data{Channel::ReliableOrdered, 0, {1}}}};
    pair.server.receive(early, pair.now);
    check(!pair.server.take_connected() && !pair.server.take_delivery(pair.now), "DATA without proof passed pending server");
    early.frames.emplace_back(Ack{0, {{0, 0}}});
    pair.server.receive(early, pair.now);
    check(pair.server.take_connected() && pair.server.take_delivery(pair.now).has_value(), "proof-bearing DATA did not establish atomically");
}

void lost_opening_packets()
{
    auto now = Time{} + 1s;
    Peer client{100, now};
    const auto first = emit(client, now); // Drop the first CONNECT.
    now += 1s;
    const auto retried = emit(client, now);
    check(retried.packet.source == first.packet.source && retried.packet.number == 1, "CONNECT retry changed CID or reused PN");
    Peer server{200, retried.packet, now};
    const auto lost = emit(server, now);
    now += 1s;
    const auto accept = emit(server, now);
    check(accept.packet.source == lost.packet.source && accept.packet.number == 1, "ACCEPT retry changed CID or reused PN");
    deliver(client, accept, now);
    check(client.take_connected(), "client did not recover after opening packet loss");

    // A server restart loses the old receive CID. An old proof cannot open its new attempt.
    const auto stale = emit(client, now);
    Peer restarted{201, retried.packet, now};
    emit(restarted, now);
    deliver(restarted, stale, now);
    check(!restarted.take_connected(), "stale proof established a new server CID");
    deliver(server, stale, now);
    check(server.take_connected(), "live server rejected its valid proof");
}

void full_size_probe()
{
    Pair pair;
    pair.accept();
    const Bytes payload(1170, 0x56);
    check(pair.client.queue(Channel::ReliableOrdered, payload, pair.now), "queue full-size RO");
    const auto before_send = pair.client.prepare(pair.now);
    const auto original = emit(pair.client, pair.now);
    check(before_send && before_send->packet.number == original.packet.number, "unsent candidate consumed a packet number");
    check(packet_size(original.packet) == 1200 && frame<Ack>(original.packet) && frame<Data>(original.packet), "full-size DATA plus handshake proof");
    pair.now += 1004ms;
    const auto probe = emit(pair.client, pair.now);
    check(probe.probe && frame<Ping>(probe.packet) && frame<Ack>(probe.packet) && !frame<Data>(probe.packet), "oversized PTO probe did not fall back to PING and proof");
    deliver(pair.server, probe, pair.now);
    check(pair.server.take_connected(), "proof on PING did not establish");
    const auto response = emit(pair.server, pair.now);
    check(frame<Ack>(response.packet), "PING did not elicit immediate ACK");
    deliver(pair.client, response, pair.now);
    pair.now += 10ms;
    const auto retry = emit(pair.client, pair.now);
    const auto *data = frame<Data>(retry.packet);
    check(data && data->sequence == 0 && data->payload == payload && retry.packet.number > original.packet.number,
          "retry failed to preserve message identity and use a new PN");
}

void channel_delivery()
{
    Pair pair;
    pair.establish();
    Packet later{Kind::Short, 200, 10, 0, {}, {
        Data{Channel::ReliableOrdered, 1, bytes("ordered-1")}, Data{Channel::ReliableUnordered, 1, bytes("unordered-1")},
        Data{Channel::UnreliableUnordered, 0, bytes("effect")}, Data{Channel::UnreliableSequenced, 1, bytes("newer")} }};
    pair.server.receive(later, pair.now);
    for (const auto expected : {"unordered-1", "effect", "newer"})
    {
        const auto item = pair.server.take_delivery(pair.now);
        check(item && item->payload == bytes(expected), "channel blocked by reliable ordering gap");
    }
    pair.server.receive(later, pair.now);
    check(!pair.server.take_delivery(pair.now), "duplicate PN delivered DATA again");
    later.number = 11;
    pair.server.receive(later, pair.now);
    check(pair.server.take_delivery(pair.now)->payload == bytes("effect") && !pair.server.take_delivery(pair.now),
          "reliable or sequenced DATA duplicated on a fresh PN");
    Packet earlier{Kind::Short, 200, 9, 0, {}, {
        Data{Channel::ReliableOrdered, 0, bytes("ordered-0")}, Data{Channel::UnreliableSequenced, 0, bytes("stale")} }};
    pair.server.receive(earlier, pair.now);
    for (const auto expected : {"ordered-0", "ordered-1"})
    {
        const auto item = pair.server.take_delivery(pair.now);
        check(item && item->payload == bytes(expected), "ordered queue did not release consecutive messages");
    }
    check(!pair.server.take_delivery(pair.now), "stale sequenced data delivered");
}

void lost_ack_and_late_completion()
{
    Pair pair;
    pair.establish();
    check(pair.client.queue(Channel::ReliableOrdered, bytes("once"), pair.now), "queue reliable DATA");
    const auto first = emit(pair.client, pair.now);
    deliver(pair.server, first, pair.now);
    check(pair.server.take_delivery(pair.now).has_value(), "first reliable delivery missing");
    auto ack_arrival = pair.now + 10ms;
    const auto lost_ack = emit(pair.server, ack_arrival);
    check(frame<Ack>(lost_ack.packet), "no application DATA ACK to lose");
    pair.now += 1004ms;
    const auto probe = emit(pair.client, pair.now);
    check(probe.probe && frame<Data>(probe.packet), "PTO did not carry retry with PING");
    deliver(pair.client, lost_ack, pair.now); // A late original ACK completes the logical message.
    deliver(pair.server, probe, pair.now);
    check(!pair.server.take_delivery(pair.now), "PTO caused duplicate reliable delivery");
    deliver(pair.client, emit(pair.server, pair.now), pair.now);
    pair.now += 1s;
    const auto remaining = pair.client.prepare(pair.now);
    check(!remaining || !frame<Data>(remaining->packet), "late ACK left a duplicate retry pending");
}

void message_credit_and_atomic_admission()
{
    Parameters small;
    small.message_credit = 1;
    Pair pair(small);
    pair.establish();
    check(pair.client.queue(Channel::ReliableOrdered, bytes("a"), pair.now) &&
          pair.client.queue(Channel::ReliableOrdered, bytes("b"), pair.now), "queue messages with single-slot receiver");
    deliver(pair.server, emit(pair.client, pair.now), pair.now);
    pair.now += 10ms;
    deliver(pair.client, emit(pair.server, pair.now), pair.now);
    check(!pair.client.prepare(pair.now), "packet ACK incorrectly replenished message credit");
    check(pair.server.take_delivery(pair.now).has_value(), "missing message ownership transfer");
    pair.now += 10ms;
    const auto update = emit(pair.server, pair.now);
    check(frame<Credit>(update.packet) && frame<Credit>(update.packet)->messages == 2, "consumption did not replenish slot credit");
    pair.now += 1004ms;
    const auto retry = emit(pair.server, pair.now);
    check(retry.probe && frame<Ping>(retry.packet) && frame<Credit>(retry.packet), "lost credit was not sent in probe");
    deliver(pair.client, retry, pair.now);
    const auto second = emit(pair.client, pair.now);
    check(frame<Data>(second.packet) && frame<Data>(second.packet)->payload == bytes("b"), "credit update did not unblock sender");

    Pair overflow(small);
    overflow.establish();
    overflow.server.receive(Packet{Kind::Short, 200, 8, 0, {}, {
        Data{Channel::ReliableOrdered, 0, {1}}, Data{Channel::ReliableUnordered, 0, {2}}}}, overflow.now);
    const auto failure = overflow.server.take_disconnected();
    check(failure && failure->failure == Failure::FlowControl && !overflow.server.take_delivery(overflow.now),
          "over-credit packet partially delivered or lacked explicit failure");
}

void recovery_invariants()
{
    Recovery recovery;
    auto now = Time{} + 1s;
    for (Number pn = 0; pn < 6; ++pn) recovery.on_sent({pn, now, 1000, {}, {}}, false);
    now += 10ms;
    recovery.on_ack(std::array{Ack{0, {{3, 3}}}}, now);
    const auto lost = recovery.detect_loss(now);
    check(lost.size() == 1 && lost.front().number == 0, "packet threshold did not find old gap");
    const auto reduced = recovery.cwnd();
    recovery.on_ack(std::array{Ack{0, {{4, 5}, {0, 2}}}}, now);
    check(recovery.in_flight() == 0 && recovery.cwnd() == reduced, "old-flight ACK grew cwnd or double-counted bytes");
    recovery.on_sent({6, now, 1000, {}, {}}, false);
    recovery.on_ack(std::array{Ack{0, {{6, 6}}}}, now + 10ms);
    check(recovery.cwnd() > reduced, "recovery failed to exit on a new packet ACK");

    ReceiveHistory history;
    history.record(140, now, true, false);
    history.record(100, now, true, false);
    const auto ack = history.make_ack(now, 1, {});
    check(ack && ack->covers(100) && !ack->covers(140), "old received PN was starved by newer ACK blocks");
    history.record(4200, now, false, false);
    check(history.too_old(100) && !history.contains(100), "receive history did not evict old packet");

    Recovery time_threshold;
    time_threshold.on_sent({0, now, 100, {}, {}}, false);
    time_threshold.on_sent({1, now, 100, {}, {}}, false);
    time_threshold.on_ack(std::array{Ack{0, {{1, 1}}}}, now + 10ms);
    const auto wake = time_threshold.loss_deadline();
    check(wake && !time_threshold.probe_deadline(), "time-threshold timer did not take priority over PTO");
    check(time_threshold.detect_loss(*wake).size() == 1, "time-threshold timer did not recover without a new receive");
}

void receive_storage_reclaims_gaps()
{
    Inbox inbox(8, 3);
    const auto first = inbox.store_reliable(Channel::ReliableOrdered, 0, bytes("aa"));
    const auto middle = inbox.store_reliable(Channel::ReliableUnordered, 1, bytes("bbb"));
    const auto last = inbox.store_reliable(Channel::ReliableOrdered, 2, bytes("ccc"));
    inbox.make_ready(middle);
    check(inbox.take()->payload == bytes("bbb"), "middle message storage was corrupted");
    const auto reclaimed = inbox.store_reliable(Channel::ReliableUnordered, 3, bytes("ddd"));
    for (const auto slot : {first, last, reclaimed}) inbox.make_ready(slot);
    for (const auto expected : {"aa", "ccc", "ddd"})
        check(inbox.take()->payload == bytes(expected), "compaction changed a live reliable payload");
}

void close_retries_and_receive_retention()
{
    Pair pair;
    pair.establish();
    check(pair.client.queue(Channel::ReliableOrdered, bytes("kept"), pair.now), "queue before close");
    deliver(pair.server, emit(pair.client, pair.now), pair.now);
    pair.client.disconnect(pair.now);
    check(!pair.client.prepare(pair.now), "graceful CLOSE bypassed reliable flush");
    pair.now += 10ms;
    deliver(pair.client, emit(pair.server, pair.now), pair.now);
    const auto close = emit(pair.client, pair.now);
    check(frame<Close>(close.packet), "graceful CLOSE missing");
    deliver(pair.server, close, pair.now);
    check(frame<Ack>(emit(pair.server, pair.now).packet), "lost CLOSE ACK missing");
    pair.now += 1s;
    const auto repeat = emit(pair.client, pair.now);
    check(frame<Close>(repeat.packet) && repeat.packet.number > close.packet.number, "CLOSE retry did not get fresh PN");
    deliver(pair.server, repeat, pair.now);
    deliver(pair.client, emit(pair.server, pair.now), pair.now);
    const auto kept = pair.server.take_delivery(pair.now);
    check(kept && kept->payload == bytes("kept"), "CLOSE discarded ready reliable data");
    const auto client_closed = pair.client.take_disconnected();
    const auto server_closed = pair.server.take_disconnected();
    check(client_closed && client_closed->failure == Failure::None && server_closed && server_closed->failure == Failure::None,
          "CLOSE handshake did not finish cleanly");
}

void fragmented_half_close()
{
    Pair pair;
    pair.establish();
    Bytes request(fragment_bytes * 3 + 19);
    for (std::size_t i = 0; i < request.size(); ++i)
        request[i] = static_cast<std::uint8_t>(i / 11);

    check(pair.client.queue(Channel::ReliableOrdered, request, pair.now), "queue large request");
    pair.client.finish_sending(pair.now);
    check(!pair.client.can_send(), "finish still accepts sends");
    bool lost_first_chunk = false;
    bool retried_first_chunk = false;
    bool lost_fin = false;
    bool lost_fin_ack = false;
    bool saw_request = false;
    bool saw_reply = false;
    bool saw_client_eof = false;
    bool saw_server_eof = false;
    bool client_closed = false;
    bool server_closed = false;
    std::optional<Number> server_fin;

    for (int step = 0; step < 5000 && !(client_closed && server_closed); ++step, pair.now += 1ms)
    {
        pair.client.tick(pair.now);
        pair.server.tick(pair.now);
        if (const auto out = pair.client.prepare(pair.now))
        {
            pair.client.submitted(*out, pair.now);
            check(packet_size(out->packet) <= datagram_limit, "fragment exceeded datagram budget");
            bool drop = false;
            if (const auto *chunk = frame<Fragment>(out->packet); chunk && chunk->index == 0)
            {
                if (!lost_first_chunk)
                    drop = lost_first_chunk = true;
                else
                    retried_first_chunk = true;
            }
            if (frame<Fin>(out->packet) && !lost_fin)
                drop = lost_fin = true;
            const auto *ack = frame<Ack>(out->packet);
            if (server_fin && ack && ack->covers(*server_fin) && !lost_fin_ack)
                drop = lost_fin_ack = true;
            if (!drop)
                deliver(pair.server, *out, pair.now);
        }
        if (const auto out = pair.server.prepare(pair.now))
        {
            pair.server.submitted(*out, pair.now);
            if (frame<Fin>(out->packet))
                server_fin = out->packet.number;
            deliver(pair.client, *out, pair.now);
        }
        if (const auto data = pair.server.take_delivery(pair.now))
        {
            check(!saw_request && data->payload == request, "fragmented ordered message arrived incomplete or twice");
            saw_request = true;
        }
        if (pair.server.take_input_closed())
        {
            check(saw_request && !saw_client_eof && pair.server.can_send(), "client FIN ended the server sending direction");
            saw_client_eof = true;
            check(pair.server.queue(Channel::ReliableUnordered, request, pair.now), "queue large reply after client FIN");
            pair.server.finish_sending(pair.now);
        }
        if (const auto data = pair.client.take_delivery(pair.now))
        {
            check(!saw_reply && data->payload == request, "fragmented unordered reply arrived incomplete or twice");
            saw_reply = true;
        }
        if (pair.client.take_input_closed())
        {
            check(saw_reply && !saw_server_eof, "server FIN preceded reply or emitted twice");
            saw_server_eof = true;
        }
        if (const auto closed = pair.client.take_disconnected())
        {
            check(closed->failure == Failure::None, "unexpected client shutdown failure");
            client_closed = true;
        }
        if (const auto closed = pair.server.take_disconnected())
        {
            check(closed->failure == Failure::None, "unexpected server shutdown failure");
            server_closed = true;
        }
    }
    check(lost_first_chunk && retried_first_chunk, "fragment retry was not exercised");
    check(lost_fin && lost_fin_ack && client_closed && server_closed, "FIN loss recovery did not complete");
}

void fragmented_credit_reservation()
{
    Parameters limits;
    limits.byte_credit = fragment_bytes * 2;
    limits.message_credit = 1;
    Pair pair(limits);
    pair.establish();
    // The tail alone must charge the full declared message and reserve its only slot.
    pair.server.receive(Packet{Kind::Short, 200, 10, 0, {}, {
        Fragment{Channel::ReliableOrdered, 0, fragment_bytes * 2, 1, Bytes(fragment_bytes, 2)}}}, pair.now);
    check(!pair.server.take_delivery(pair.now), "partial message escaped the inbox");
    pair.server.receive(Packet{Kind::Short, 200, 11, 0, {}, {
        Data{Channel::ReliableUnordered, 0, Bytes{3}}}}, pair.now);
    const auto closed = pair.server.take_disconnected();
    check(closed && closed->failure == Failure::FlowControl && closed->incomplete_receive,
          "partial fragment did not reserve full reliable credit");
}

void simultaneous_close()
{
    Pair pair;
    pair.establish();
    pair.client.disconnect(pair.now);
    pair.server.disconnect(pair.now);
    const auto first = emit(pair.client, pair.now);
    const auto second = emit(pair.server, pair.now);
    deliver(pair.server, first, pair.now);
    deliver(pair.client, second, pair.now);
    check(!pair.client.take_disconnected() && !pair.server.take_disconnected(), "crossed CLOSE mistaken for ACK");
    const auto first_ack = emit(pair.client, pair.now);
    const auto second_ack = emit(pair.server, pair.now);
    deliver(pair.server, first_ack, pair.now);
    deliver(pair.client, second_ack, pair.now);
    check(pair.client.take_disconnected()->failure == Failure::None &&
          pair.server.take_disconnected()->failure == Failure::None, "simultaneous closes did not complete");
}
} // namespace

int main()
{
    try
    {
        wire_format();
        lost_final_ack();
        invalid_handshake_proofs();
        lost_opening_packets();
        full_size_probe();
        channel_delivery();
        lost_ack_and_late_completion();
        message_credit_and_atomic_admission();
        recovery_invariants();
        receive_storage_reclaims_gaps();
        close_retries_and_receive_retention();
        simultaneous_close();
        fragmented_half_close();
        fragmented_credit_reservation();
        std::cout << "Transport simulations passed\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
