#include "peer.hpp"

#include <algorithm>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <source_location>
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

Outbound emit(Peer &peer, Time now, std::source_location at = std::source_location::current())
{
    peer.tick(now);
    auto candidate = peer.prepare(now);
    if (!candidate)
        throw std::runtime_error("expected a send candidate at test line " + std::to_string(at.line()));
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

void update_window()
{
    Recovery recovery;
    const auto cwnd = recovery.cwnd();
    const auto reserve = Recovery::update_reserve;
    check(recovery.bulk_available() + reserve == cwnd, "idle reserve does not match configuration");
    recovery.on_sent({1, Time{}, cwnd - reserve, {}, {}}, false);
    check(!recovery.bulk_available() && recovery.available() == reserve, "bulk took update allowance");
    if (reserve < 100)
        return;

    for (bool mixed : {false, true})
    {
        Pair pair;
        pair.establish();
        auto &client = pair.client;
        check(client.queue(Channel::ReliableOrdered, Bytes(64000), pair.now), "queue window filler");
        std::size_t flight = 0;
        while (cwnd - reserve - flight > datagram_limit)
        {
            const auto packet = emit(client, pair.now);
            flight += packet_size(packet.packet);
            check(!packet.probe && flight <= cwnd - reserve, "bulk exceeded reduced window");
            pair.now += 50ms;
        }
        if (mixed)
            check(client.queue(Channel::UnreliableUnordered, Bytes(64), pair.now), "queue mixed update");
        if (const auto last = client.prepare(pair.now))
        {
            flight += packet_size(last->packet);
            const auto *update = frame<Data>(last->packet);
            check(!mixed || (update && !reliable(update->channel)), "mixed packet skipped update");
            const auto update_bytes = mixed ? data_header_size(update->channel) + update->payload.size() : 0;
            check(flight <= cwnd && flight - update_bytes <= cwnd - reserve,
                  "reliable frames consumed update allowance");
            client.submitted(*last, pair.now);
            pair.now += 50ms;
        }
        check(!client.prepare(pair.now) && client.wakeup(pair.now, false) > pair.now,
              "reserve-blocked bulk caused a busy wake");
        check(client.send_statistics(pair.now, false).blocker == SendBlocker::CongestionWindow,
              "diagnostics overlooked the bulk ceiling");
        if (!mixed)
        {
            check(client.queue(Channel::UnreliableSequenced, Bytes(64), pair.now), "queue reserved update");
            check(client.wakeup(pair.now, false) == pair.now, "reserved send opportunity lost");
            const auto out = emit(client, pair.now);
            check(!out.probe && frame<Data>(out.packet) && !frame<Fragment>(out.packet) &&
                  flight + packet_size(out.packet) <= cwnd, "update failed to use reserved bytes safely");
        }
        client.receive(Packet{Kind::Short, client.local_id(), 10, 0, {}, {Ack{0, {{2, 3}}}}}, pair.now + 50ms);
        const auto resumed = emit(client, pair.now + 100ms);
        check(frame<Fragment>(resumed.packet), "ACK did not reopen bulk window");
    }
}

void update_priority()
{
    constexpr auto ordered = Channel::ReliableOrdered;
    constexpr auto events = Channel::UnreliableUnordered;
    constexpr auto snapshots = Channel::UnreliableSequenced;
    for (auto channel : {events, snapshots})
    {
        Pair pair;
        pair.establish();
        auto &client = pair.client;
        check(client.queue(ordered, Bytes(4096), pair.now), "queue bulk before update");
        check(client.queue(channel, Bytes(64), pair.now), "queue small update");
        const auto candidate = client.prepare(pair.now);
        const auto out = emit(client, pair.now);
        check(candidate && encode(candidate->packet) == encode(out.packet), "prepare consumed priority");
        const auto *first = std::get_if<Data>(&out.packet.frames.front());
        check(first && first->channel == channel && frame<Fragment>(out.packet),
              "update did not precede a shortened reliable fragment");
        check(packet_size(out.packet) == datagram_limit, "mixed packet did not use available room");
        deliver(pair.server, out, pair.now);
        const auto ready = pair.server.take_delivery(pair.now);
        check(ready && ready->channel == channel, "update blocked by incomplete reliable message");
    }

    Pair control;
    control.establish();
    control.client.receive(Packet{Kind::Short, control.client.local_id(), 10, 0, {}, {Ping{}}}, control.now);
    check(control.client.queue(events, Bytes(64), control.now), "queue update with due ACK");
    check(control.client.queue(ordered, Bytes(4096), control.now), "queue bulk with due ACK");
    const auto packet = emit(control.client, control.now).packet;
    check(packet.frames.size() >= 3 && std::holds_alternative<Ack>(packet.frames.front()) &&
          std::get<Data>(packet.frames[1]).channel == events && frame<Fragment>(packet),
          "due ACK and update did not precede bulk");

    Pair flood;
    flood.establish();
    for (int i = 0; i < 2; ++i)
        for (auto channel : {events, snapshots})
            check(flood.client.queue(channel, Bytes(1100), flood.now), "queue update flood");
    check(flood.client.queue(ordered, Bytes(4096), flood.now), "queue reliable under flood");
    for (auto expected : {events, ordered, snapshots})
    {
        const auto out = emit(flood.client, flood.now);
        if (expected == ordered)
            check(frame<Fragment>(out.packet), "sustained updates starved reliable work");
        else
            check(frame<Data>(out.packet) && frame<Data>(out.packet)->channel == expected,
                  "update channels did not rotate");
        flood.now += 50ms;
    }
}

void retry_priority()
{
    Pair pair;
    pair.establish();
    auto &client = pair.client;
    const auto ch = Channel::ReliableUnordered;
    check(client.queue(ch, Bytes(60), pair.now), "queue retry source");
    const auto pn = emit(client, pair.now).packet.number;
    for (int i = 0; i < 3; ++i)
    {
        pair.now += 20ms;
        check(client.queue(ch, Bytes{1}, pair.now), "queue ACK source");
        emit(client, pair.now);
    }
    pair.now += 10ms;
    client.receive(Packet{Kind::Short, client.local_id(), 10, 0, {}, {Ack{0, {{pn+1, pn+3}}}}}, pair.now);
    check(client.queue(Channel::ReliableOrdered, Bytes(4096), pair.now), "queue competing fresh work");
    check(client.queue(Channel::UnreliableSequenced, Bytes(64), pair.now), "queue update ahead of retry");
    const auto out = emit(client, pair.now);
    const auto &frames = out.packet.frames;
    check(frames.size() >= 3 && std::get<Data>(frames[0]).channel == Channel::UnreliableSequenced &&
          std::get<Data>(frames[1]).channel == ch && std::get<Data>(frames[1]).sequence == 0 &&
          std::holds_alternative<Fragment>(frames[2]), "expected update, cross-channel retry, then fresh data");
}

void ack_readiness()
{
    Pair pair;
    pair.accept();
    check(pair.client.wakeup(pair.now, false) == pair.now, "handshake proof did not wake");
    deliver(pair.server, emit(pair.client, pair.now), pair.now);
    deliver(pair.client, emit(pair.server, pair.now), pair.now);
    deliver(pair.server, emit(pair.client, pair.now), pair.now);
    pair.now += 10ms;

    check(pair.client.queue(Channel::ReliableOrdered, Bytes{1}, pair.now), "queue delayed ACK source");
    deliver(pair.server, emit(pair.client, pair.now), pair.now);
    const auto deadline = pair.now + 5ms;
    check(pair.server.wakeup(pair.now, false) == deadline, "incorrect delayed ACK deadline");
    check(!pair.server.prepare(deadline - 1us), "delayed ACK sent early");
    const auto ack = emit(pair.server, deadline);
    check(frame<Ack>(ack.packet), "delayed ACK missing");

    // Use the remaining standalone ACK allowance, then check its exact reset time.
    for (Number pn = 10; pn <= 41; ++pn)
    {
        pair.server.receive(Packet{Kind::Short, pair.server.local_id(), pn, 0, {}, {Ping{}}}, deadline);
        if (pn < 41)
            emit(pair.server, deadline);
    }
    check(!pair.server.prepare(deadline), "standalone ACK budget exceeded");
    check(pair.server.wakeup(deadline, false) == deadline + 5ms, "ACK budget did not defer wakeup");
    const auto resumed = emit(pair.server, deadline + 5ms);
    check(frame<Ack>(resumed.packet), "ACK budget did not reopen");
}

void readiness_does_not_commit()
{
    Pair pair;
    pair.establish();
    auto &client = pair.client;
    client.enable_send_statistics();
    check(client.queue(Channel::ReliableOrdered, Bytes(1500, 7), pair.now), "queue fragmented message");
    const auto original = client.prepare(pair.now);
    check(original && frame<Fragment>(original->packet), "expected first slice");
    check(client.wakeup(pair.now, false) == pair.now, "sendable slice did not wake immediately");
    check(client.wakeup(pair.now, true) != pair.now, "blocked socket requested another send");
    check(client.send_statistics(pair.now, true).blocker == SendBlocker::Socket, "missing socket blocker");
    const auto again = client.prepare(pair.now);
    check(again && encode(again->packet) == encode(original->packet), "readiness changed pending packet");

    client.submitted(*original, pair.now);
    const auto next = client.wakeup(pair.now, false);
    check(next && *next > pair.now, "partial message bypassed pacing");
    const auto tail = emit(client, *next);
    const auto slice = frame<Fragment>(tail.packet);
    check(slice && slice->offset + slice->payload.size() == 1500, "missing partial message tail");

    const auto probe_at = client.wakeup(*next, false);
    check(probe_at && *probe_at > *next, "retained bytes caused an immediate wake");
    check(!client.prepare(*probe_at - 1us), "in-flight bytes were repeated before PTO");
    check(client.wakeup(*probe_at, false) == probe_at, "due probe did not wake");
    const auto probe = emit(client, *probe_at);
    check(probe.probe && frame<Ping>(probe.packet) && frame<Fragment>(probe.packet),
          "real probe lost its in-flight slice");
}

void oldest_delivery_per_channel()
{
    Pair pair;
    pair.establish();
    auto &client = pair.client;
    const auto start = pair.now;
    check(client.queue(Channel::ReliableOrdered, Bytes{1}, start), "queue first ordered");
    const auto first = emit(client, start);
    check(client.queue(Channel::ReliableUnordered, Bytes{2}, start + 20ms), "queue unordered");
    emit(client, start + 20ms);
    check(client.queue(Channel::ReliableOrdered, Bytes{3}, start + 40ms), "queue second ordered");
    emit(client, start + 40ms);

    const auto pn = first.packet.number;
    client.receive(Packet{Kind::Short, client.local_id(), 10, 0, {}, {Ack{0, {{pn, pn}}}}}, start + 60ms);
    // Ignore send opportunities so only the independent timer deadlines are visible.
    const auto deadline = start + 20ms + 30s;
    check(client.wakeup(start + 60ms, true) == deadline, "wrong channel chosen after retiring oldest send");
    const auto probe = emit(client, start + 2s);
    check(probe.probe, "expected a retransmission probe");
    check(client.wakeup(start + 2s, true) == deadline, "probe restarted the delivery timer");
    client.tick(deadline - 1us);
    check(!client.take_disconnected(), "delivery timeout fired early");
    client.tick(deadline);
    const auto event = client.take_disconnected();
    check(event && event->failure == Failure::DeliveryTimeout, "oldest outstanding delivery did not expire");
}

void late_ack_removes_retry_work()
{
    Pair pair;
    pair.establish();
    auto &client = pair.client;
    const auto channel = Channel::ReliableOrdered;
    check(client.queue(channel, Bytes{1}, pair.now), "queue lost DATA");
    const auto first = emit(client, pair.now).packet.number;
    for (int i = 0; i < 3; ++i)
    {
        pair.now += 20ms;
        check(client.queue(channel, Bytes{2}, pair.now), "queue later DATA");
        emit(client, pair.now);
    }
    pair.now += 10ms;
    const auto last = first + 3;
    client.receive(Packet{Kind::Short, client.local_id(), 10, 0, {}, {Ack{0, {{first + 1, last}}}}}, pair.now);
    const auto retry = client.prepare(pair.now);
    check(retry && frame<Data>(retry->packet) && frame<Data>(retry->packet)->sequence == 0,
          "loss did not schedule the missing sequence");
    client.receive(Packet{Kind::Short, client.local_id(), 11, 0, {}, {Ack{0, {{first, first}}}}}, pair.now);
    check(!client.prepare(pair.now), "late ACK left retry work");
    check(client.queue(channel, Bytes{3}, pair.now), "queue fresh DATA");
    const auto fresh = emit(client, pair.now);
    check(frame<Data>(fresh.packet) && frame<Data>(fresh.packet)->sequence == 4, "stale retry blocked new work");
}

void wire_format()
{
    const Packet connect{Kind::Connect, 0, 0, 100};
    auto encoded = encode(connect);
    check(encoded.size() == 30 && encoded[0] == 0x80 && encoded[1] == 6, "CONNECT wire layout");
    check(decode(encoded).has_value(), "CONNECT round trip");
    auto previous = encoded;
    previous[1] = wire_version - 1;
    check(!decode(previous), "previous wire version accepted");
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

void duplicate_packet_ack()
{
    Pair pair;
    pair.establish();
    check(pair.client.queue(Channel::UnreliableUnordered, bytes("event"), pair.now), "queue failed");
    const auto data = emit(pair.client, pair.now);
    deliver(pair.server, data, pair.now);
    deliver(pair.server, data, pair.now + 1ms);
    check(!pair.server.prepare(pair.now + 1ms), "duplicate PN accelerated the delayed ACK");
    check(frame<Ack>(emit(pair.server, pair.now + 5ms).packet), "original ACK was lost");
    deliver(pair.server, data, pair.now + 6ms);
    check(!pair.server.prepare(pair.now + 6ms) && !pair.server.prepare(pair.now + 11ms),
          "duplicate PN scheduled another ACK");
}

void channel_delivery()
{
    Pair pair;
    pair.establish();
    Packet later{Kind::Short, 200, 10, 0, {}, {
        Data{Channel::ReliableOrdered, 1, bytes("ordered-1")}, Data{Channel::ReliableUnordered, 1, bytes("unordered-1")},
        Data{Channel::UnreliableUnordered, 0, bytes("effect")}, Data{Channel::UnreliableSequenced, 1, bytes("newer")} }};
    pair.server.receive(later, pair.now);
    for (const auto expected : {"effect", "newer", "unordered-1"})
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

void bounded_inbox_priority()
{
    Inbox inbox(4, 2);
    const auto reliable = Channel::ReliableOrdered;
    const auto update = Channel::UnreliableUnordered;
    // Keep both rings backlogged through multiple wraps. Check FIFO within each class.
    for (Number i = 0; i < 2; ++i)
    {
        inbox.make_ready(inbox.store_reliable(reliable, i, bytes("r")));
        check(inbox.push_unreliable({update, i, bytes("u")}), "initial update");
    }
    for (Number i = 0; i < 150; ++i)
    {
        for (Number j = 0; j < 4; ++j)
        {
            const auto item = inbox.take();
            const Number pn = 4 * i + j;
            check(item && item->channel == update && item->packet_number == pn, "update burst order");
            check(inbox.push_unreliable({update, pn + 2, bytes("u")}), "refill update ring");
        }
        const auto item = inbox.take();
        check(item && item->channel == reliable && item->packet_number == i, "reliable turn missed");
        inbox.make_ready(inbox.store_reliable(reliable, i + 2, bytes("r")));
    }
}

void selective_inbox_delivery()
{
    Inbox inbox(4, 1);
    const auto reliable = Channel::ReliableOrdered;
    const auto update = Channel::UnreliableUnordered;
    inbox.make_ready(inbox.store_reliable(reliable, 1, bytes("r")));
    check(!inbox.take_unreliable() && !inbox.empty(), "empty update poll consumed reliable data");
    for (Number i = 0; i < 6; ++i)
        check(inbox.push_unreliable({update, i, bytes("u")}), "queue update");
    for (Number i = 0; i < 5; ++i)
    {
        const auto item = inbox.take_unreliable();
        check(item && item->packet_number == i, "explicit update selection was throttled");
    }
    const auto scheduled = inbox.take();
    check(scheduled && scheduled->channel == reliable, "scheduler ignored explicit burst");
    check(!inbox.take_reliable() && !inbox.empty(), "empty reliable poll consumed update");
    inbox.make_ready(inbox.store_reliable(reliable, 2, bytes("next")));
    const auto selected = inbox.take_reliable();
    check(selected && selected->payload == bytes("next"), "explicit reliable selection failed");
    const auto last = inbox.take();
    check(last && last->packet_number == 5 && inbox.empty() && !inbox.take(), "drain failed");
}

void sequenced_fifo_delivery()
{
    Pair pair;
    pair.establish();
    auto &server = pair.server;
    const auto snapshot = Channel::UnreliableSequenced;
    const auto event = Channel::UnreliableUnordered;
    server.receive(Packet{Kind::Short, server.local_id(), 10, 0, {}, {
        Data{event, 0, bytes("before")}, Data{snapshot, 3, bytes("old")}, Data{event, 0, bytes("after")}}}, pair.now);
    server.receive(Packet{Kind::Short, server.local_id(), 11, 0, {}, {Data{snapshot, 5, bytes("new")}}}, pair.now);
    server.receive(Packet{Kind::Short, server.local_id(), 12, 0, {}, {Data{snapshot, 4, bytes("stale")}}}, pair.now);

    for (const auto expected : {"before", "old", "after", "new"})
    {
        const auto item = server.take_delivery(pair.now);
        check(item && item->payload == bytes(expected), "unreliable FIFO lost or reordered data");
    }
    check(!server.take_delivery(pair.now), "stale sequence entered the FIFO");

    server.receive(Packet{Kind::Short, server.local_id(), 13, 0, {}, {
        Data{snapshot, 5, bytes("duplicate")}, Data{snapshot, 6, bytes("next")}}}, pair.now);
    const auto next = server.take_delivery(pair.now);
    check(next && next->payload == bytes("next") && !server.take_delivery(pair.now),
          "duplicate sequence accepted or next update lost");
}

void sequenced_fifo_at_capacity()
{
    Pair pair;
    pair.establish();
    auto &server = pair.server;
    const auto send = [&](Number pn, Number sequence) {
        server.receive(Packet{Kind::Short, server.local_id(), pn, 0, {}, {
            Data{Channel::UnreliableSequenced, sequence, bytes("update")}}}, pair.now);
    };
    for (Number i = 0; i < 128; ++i)
        send(10 + i, i);
    send(138, 129); // Evict sequence 0 and advance the sequence filter.
    send(139, 128); // Stale arrivals must not evict anything.
    for (Number i = 1; i <= 128; ++i)
    {
        const auto item = server.take_delivery(pair.now);
        check(item && item->packet_number == 10 + i, "sequenced overflow or stale filtering failed");
    }
    check(!server.take_delivery(pair.now), "sequenced queue exceeded capacity");
}

void unreliable_queue_isolation()
{
    Inbox inbox(4, 1);
    const auto uu = Channel::UnreliableUnordered;
    const auto us = Channel::UnreliableSequenced;
    for (Number i = 0; i < 128; ++i)
        check(inbox.push_unreliable({uu, i, bytes("event")}), "UU rejected early");
    check(inbox.push_unreliable({uu, 128, bytes("new")}), "full UU rejected newest event");
    for (Number i = 0; i < 130; ++i)
        check(inbox.push_unreliable({us, i, bytes("state")}), "UU blocked US");

    inbox.make_ready(inbox.store_reliable(Channel::ReliableOrdered, 0, bytes("r")));
    for (Number i = 0; i < 128; ++i)
    {
        const auto event = inbox.take();
        const auto state = inbox.take_unreliable();
        check(event && event->channel == uu && event->packet_number == i + 1, "UU head-drop, order or isolation");
        check(state && state->channel == us && state->packet_number == i + 2, "US order or isolation");
        if (i == 1)
        {
            const auto reliable = inbox.take();
            check(reliable && reliable->channel == Channel::ReliableOrdered, "mixed burst skipped reliable turn");
        }
    }
    check(inbox.empty() && !inbox.take_unreliable(), "unreliable queues did not drain");
}

void send_budget_reserves_unreliable_capacity()
{
    Pair bytes_full;
    bytes_full.establish();
    const Bytes bulk(256 * 1024, 1);
    const Bytes update(1024, 2);
    check(bytes_full.client.queue(Channel::ReliableOrdered, bulk, bytes_full.now) &&
          bytes_full.client.queue(Channel::ReliableUnordered, bulk, bytes_full.now),
          "two maximum reliable messages did not fit");
    for (int i = 0; i < 2; ++i)
    {
        check(bytes_full.client.queue(Channel::UnreliableUnordered, update, bytes_full.now) &&
              bytes_full.client.queue(Channel::UnreliableSequenced, update, bytes_full.now),
              "reliable traffic exhausted the unreliable byte reserve");
    }
    bytes_full.client.disconnect(bytes_full.now);
    const auto after_close = bytes_full.client.send_statistics(bytes_full.now, false);
    check(after_close.retained_payload_bytes == 2 * bulk.size() && after_close.retained_messages == 2,
          "disconnect did not release the reserved unreliable work");

    Pair slots_full;
    slots_full.establish();
    const Bytes tiny{1};
    for (int i = 0; i < 8192; ++i)
        check(slots_full.client.queue(Channel::ReliableOrdered, tiny, slots_full.now),
              "reliable message limit shrank");
    check(!slots_full.client.queue(Channel::ReliableOrdered, tiny, slots_full.now),
          "reliable traffic used the unreliable message reserve");
    for (int i = 0; i < 64; ++i)
        check(slots_full.client.queue(Channel::UnreliableUnordered, tiny, slots_full.now),
              "reliable traffic exhausted the unreliable message reserve");
    check(!slots_full.client.queue(Channel::UnreliableSequenced, tiny, slots_full.now),
          "combined send message limit did not apply");

    Pair unreliable_only;
    unreliable_only.establish();
    for (int i = 0; i < 512; ++i)
        check(unreliable_only.client.queue(Channel::UnreliableUnordered, update, unreliable_only.now),
              "unreliable-only burst no longer fits the existing byte limit");
    check(!unreliable_only.client.queue(Channel::UnreliableUnordered, tiny, unreliable_only.now),
          "unreliable traffic exceeded its own byte limit");
    emit(unreliable_only.client, unreliable_only.now);
    check(unreliable_only.client.queue(Channel::UnreliableUnordered, update, unreliable_only.now),
          "socket submission did not free unreliable capacity");
}

void reliable_pending_budget_tracks_fragment_retries()
{
    const Bytes bulk(256 * 1024, 1);
    const Bytes tiny{2};
    for (const bool retry_before_ack : {false, true})
    {
        Pair pair;
        pair.establish();
        auto &client = pair.client;
        const auto channel = Channel::ReliableOrdered;
        check(client.queue(channel, bulk, pair.now) && client.queue(channel, bulk, pair.now),
              "two messages did not fill the reliable pending budget");
        check(!client.queue(channel, tiny, pair.now), "reliable pending limit did not apply");

        const auto candidate = client.prepare(pair.now);
        check(candidate && frame<Fragment>(candidate->packet), "expected a prepared first fragment");
        check(!client.queue(channel, tiny, pair.now), "preparing a packet freed pending capacity");
        const auto first_pn = candidate->packet.number;
        const auto first_size = frame<Fragment>(candidate->packet)->payload.size();
        client.submitted(*candidate, pair.now);
        check(client.send_statistics(pair.now, false).retained_payload_bytes == 2 * bulk.size(),
              "sending a fragment freed memory before acknowledgment");

        std::size_t sent = first_size;
        for (int i = 0; i < 3; ++i)
        {
            pair.now += 50ms;
            const auto out = emit(client, pair.now);
            const auto *fragment = frame<Fragment>(out.packet);
            check(fragment && fragment->offset == sent, "expected fresh sequential fragments");
            sent += fragment->payload.size();
        }
        const Bytes more(sent - first_size + 1, 3);
        check(client.queue(channel, more, pair.now), "submitted bytes did not free reliable admission capacity");

        // ACK the next three packets while leaving the first fragment missing.
        pair.now += 1ms;
        client.receive(Packet{Kind::Short, client.local_id(), 10, 0, {}, {Ack{0, {{first_pn + 1, first_pn + 3}}}}},
                       pair.now);
        check(!client.queue(channel, tiny, pair.now), "a scheduled retry did not reclaim pending capacity");

        if (retry_before_ack)
        {
            pair.now += 50ms;
            const auto retry = emit(client, pair.now);
            const auto *fragment = frame<Fragment>(retry.packet);
            check(fragment && fragment->offset == 0 && fragment->payload.size() == first_size,
                  "the pending limit blocked recovery of an accepted fragment");
        }

        // A late ACK cancels a queued retry, or leaves the budget alone if it already went out.
        const auto late_ack = Ack{0, {{first_pn, first_pn}}};
        client.receive(Packet{Kind::Short, client.local_id(), 11, 0, {}, {late_ack}}, pair.now);
        client.receive(Packet{Kind::Short, client.local_id(), 12, 0, {}, {late_ack}}, pair.now);
        check(client.queue(channel, Bytes(first_size - 1, 4), pair.now),
              "retry submission or late ACK leaked pending capacity");
        check(!client.queue(channel, tiny, pair.now), "retry or duplicate ACK freed excess capacity");
    }
}

void reliable_pending_budget_ignores_in_flight_probe_copies()
{
    Pair pair;
    pair.establish();
    const auto channel = Channel::ReliableOrdered;
    check(pair.client.queue(channel, bytes("probe"), pair.now), "could not queue probe source");
    emit(pair.client, pair.now);

    const Bytes bulk(256 * 1024, 1);
    check(pair.client.queue(channel, bulk, pair.now) && pair.client.queue(channel, bulk, pair.now),
          "in-flight DATA still occupied the pending budget");
    pair.now += 1100ms;
    const auto probe = emit(pair.client, pair.now);
    check(probe.probe && frame<Data>(probe.packet) && frame<Data>(probe.packet)->payload == bytes("probe"),
          "expected a probe repeating in-flight DATA");
    check(!pair.client.queue(channel, Bytes{2}, pair.now), "a probe copy freed unscheduled pending bytes");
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
    check(pair.client.wakeup(pair.now, false) > pair.now, "credit-blocked queue caused a busy loop");
    check(pair.client.send_statistics(pair.now, false).blocker == SendBlocker::FlowCredit,
          "credit-blocked queue reported the wrong blocker");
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
    check(!pair.server.take_delivery(pair.now, Peer::ReceiveMode::Unreliable) && pair.server.has_ready_delivery(),
          "filtered poll discarded reliable message after close");
    const auto kept = pair.server.take_delivery(pair.now, Peer::ReceiveMode::Reliable);
    check(kept && kept->payload == bytes("kept"), "CLOSE discarded ready reliable data");
    const auto client_closed = pair.client.take_disconnected();
    const auto server_closed = pair.server.take_disconnected();
    check(client_closed && client_closed->failure == Failure::None && server_closed && server_closed->failure == Failure::None,
          "CLOSE handshake did not finish cleanly");
}

void packed_fragments_and_probes()
{
    Pair pair;
    pair.establish();
    const Bytes first(1171, 1), second(1171, 2);
    check(pair.client.queue(Channel::ReliableOrdered, first, pair.now), "queue first packed message");
    check(pair.client.queue(Channel::ReliableOrdered, second, pair.now), "queue second packed message");
    const auto start = emit(pair.client, pair.now);
    pair.now += 50ms;
    const auto packed = emit(pair.client, pair.now);
    const auto fragment_count = std::ranges::count_if(packed.packet.frames,
        [](const Frame &item) { return std::holds_alternative<Fragment>(item); });
    check(fragment_count == 2, "packet did not pack a fragment tail and a new message slice");
    deliver(pair.server, packed, pair.now);
    check(!pair.server.take_delivery(pair.now), "incomplete ordered message was delivered");
    deliver(pair.server, start, pair.now);
    const auto first_message = pair.server.take_delivery(pair.now);
    check(first_message && first_message->payload == first, "out-of-order slice reassembly failed");
    pair.now += 50ms;
    deliver(pair.server, emit(pair.client, pair.now), pair.now);
    const auto second_message = pair.server.take_delivery(pair.now);
    check(second_message && second_message->payload == second, "packed message reassembly failed");

    Pair stalled;
    stalled.establish();
    check(stalled.client.queue(Channel::ReliableOrdered, Bytes{1}, stalled.now), "queue reliable probe source");
    emit(stalled.client, stalled.now); // Drop it so PTO can repeat it.
    check(stalled.client.queue(Channel::UnreliableUnordered, Bytes{2}, stalled.now), "queue update");
    check(stalled.client.queue(Channel::UnreliableUnordered, Bytes{3}, stalled.now), "queue second update");
    stalled.now += 1100ms;
    const auto pto = emit(stalled.client, stalled.now);
    const auto data_count = std::ranges::count_if(pto.packet.frames,
        [](const Frame &item) { return std::holds_alternative<Data>(item); });
    check(pto.probe && frame<Ping>(pto.packet) && data_count == 3,
          "PTO did not use the shared packer for queued and outstanding data");
}

void ack_intervals_and_persistent_loss()
{
    ReceiveHistory history;
    const auto now = Time{} + 1s;
    for (const Number pn : {1, 3, 2})
        history.record(pn, now, true, false);
    const auto merged = history.make_ack(now, 1, {});
    check(merged && merged->ranges.size() == 1 && merged->covers(1) && merged->covers(3),
          "out-of-order packet did not merge two ACK intervals");
    check(!history.make_ack(now, 1, {*merged}), "repeated a staged ACK");
    history.record(4098, now, true, false);
    const auto trimmed = history.make_ack(now, 1, {});
    check(trimmed && trimmed->covers(3) && !trimmed->covers(2), "ACK interval did not trim expired history");
    history.sent(*trimmed);
    check(history.make_ack(now, 1, {})->covers(4098), "ACK history lost a later pending interval");

    const auto window_after_loss = [&](bool known_ack_only, bool acknowledged_gap)
    {
        Recovery recovery;
        const auto send = [&](Number pn, Time when)
        {
            recovery.on_sent({pn, when, datagram_limit, {}, {}}, false);
        };
        send(1, now);
        recovery.on_ack(std::array{Ack{0, {{1, 1}}}}, now + 1ms);
        send(2, now + 2ms);
        if (known_ack_only)
            recovery.on_ack_only_sent(3);
        send(4, now + 102ms);
        send(5, now + 103ms);
        if (acknowledged_gap)
            recovery.on_ack(std::array{Ack{0, {{3, 3}}}}, now + 104ms);
        recovery.on_ack(std::array{Ack{0, {{5, 5}}}}, now + 104ms);
        check(recovery.detect_loss(now + 110ms).size() == 2, "loss probe did not detect both packets");
        return recovery.cwnd();
    };
    check(window_after_loss(true, false) == 2 * datagram_limit, "ACK-only gap masked persistent loss");
    check(window_after_loss(true, true) > 2 * datagram_limit, "acknowledged gap did not break the loss span");
    check(window_after_loss(false, false) > 2 * datagram_limit, "unknown gap did not break the loss span");
}

void fragmented_half_close()
{
    Pair pair;
    pair.establish();
    Bytes request(3 * 1024 + 19);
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
            if (const auto *chunk = frame<Fragment>(out->packet); chunk && chunk->offset == 0)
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
    constexpr Number test_slice = 1024;
    limits.byte_credit = test_slice * 2;
    limits.message_credit = 1;
    Pair pair(limits);
    pair.establish();
    // The tail alone must charge the full declared message and reserve its only slot.
    pair.server.receive(Packet{Kind::Short, 200, 10, 0, {}, {
        Fragment{Channel::ReliableOrdered, 0, test_slice * 2, test_slice, Bytes(test_slice, 2)}}}, pair.now);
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
        update_window();
        update_priority();
        retry_priority();
        ack_readiness();
        readiness_does_not_commit();
        oldest_delivery_per_channel();
        late_ack_removes_retry_work();
        lost_final_ack();
        invalid_handshake_proofs();
        lost_opening_packets();
        full_size_probe();
        duplicate_packet_ack();
        channel_delivery();
        bounded_inbox_priority();
        selective_inbox_delivery();
        sequenced_fifo_delivery();
        sequenced_fifo_at_capacity();
        unreliable_queue_isolation();
        send_budget_reserves_unreliable_capacity();
        reliable_pending_budget_tracks_fragment_retries();
        reliable_pending_budget_ignores_in_flight_probe_copies();
        lost_ack_and_late_completion();
        message_credit_and_atomic_admission();
        recovery_invariants();
        receive_storage_reclaims_gaps();
        close_retries_and_receive_retention();
        simultaneous_close();
        packed_fragments_and_probes();
        ack_intervals_and_persistent_loss();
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
