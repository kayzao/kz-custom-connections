// Scripted network clients for the real Sauerbraten dedicated server.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "game.h"
#include "transport.hpp"

namespace
{
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
constexpr int edit_mode = 1;
constexpr int warmup_sequence = 60000;

struct Samples
{
    explicit Samples(int offers) : sent(offers) {}

    void offered(int sequence) { sent.at(sequence) = Clock::now(); }

    void received(int sequence)
    {
        if (sequence < 0 || static_cast<std::size_t>(sequence) >= sent.size())
            return;
        auto &stamp = sent[sequence];
        if (stamp == Clock::time_point{})
            return;
        delay.push_back(std::chrono::duration<double, std::milli>(Clock::now() - stamp).count());
        stamp = {};
    }

    void print(const char *name)
    {
        std::sort(delay.begin(), delay.end());
        std::printf("\"%s\":{\"offered\":%zu,\"received\":%zu,\"p50_ms\":", name, sent.size(), delay.size());
        percentile(50);
        std::printf(",\"p95_ms\":");
        percentile(95);
        std::printf("}");
    }

    std::vector<Clock::time_point> sent;
    std::vector<double> delay;

private:
    void percentile(unsigned percent)
    {
        if (delay.empty())
            std::printf("null");
        else
            std::printf("%.3f", delay[(delay.size() * percent + 99) / 100 - 1]);
    }
};

class Client
{
public:
    Client(const ENetAddress &address, const char *name) : name_(name)
    {
        host_.reset(cube_host_create(nullptr, 1, 3, 0, 0));
        if (!host_ || !(peer_ = cube_host_connect(host_.get(), &address, 3, 0)))
            throw std::runtime_error("could not start game connection");
    }

    void poll(unsigned timeout)
    {
        ENetEvent event{};
        for (int n = 0; n < 64; ++n)
        {
            const int result = cube_host_service(host_.get(), &event, timeout);
            if (result < 0)
                throw std::runtime_error("game transport failed");
            if (result == 0)
                break;
            if (event.type == ENET_EVENT_TYPE_DISCONNECT)
                throw std::runtime_error("server disconnected trial client, reason " + std::to_string(event.data));
            if (event.type == ENET_EVENT_TYPE_RECEIVE)
            {
                const std::unique_ptr<ENetPacket, decltype(&enet_packet_destroy)> packet(event.packet, enet_packet_destroy);
                ucharbuf data(packet->data, static_cast<int>(packet->dataLength));
                if (event.channelID == 0)
                    positions(data);
                else if (event.channelID == 1)
                    messages(data);
            }
            timeout = 0;
        }
    }

    void select_map()
    {
        packetbuf packet(32, ENET_PACKET_FLAG_RELIABLE);
        putint(packet, N_MAPVOTE);
        sendstring("", packet);
        putint(packet, edit_mode);
        send(packet, 1);
    }

    void edit()
    {
        packetbuf packet(32, ENET_PACKET_FLAG_RELIABLE);
        putint(packet, N_EDITMODE);
        putint(packet, 1);
        send(packet, 1);
    }

    void position(int sequence)
    {
        packetbuf packet(32);
        putint(packet, N_POS);
        putuint(packet, player);
        packet.put(0); // physics state
        putuint(packet, 0); // short coordinates, no falling
        packet.put(sequence & 0xff);
        packet.put((sequence >> 8) & 0xff);
        const uchar stationary_tail[10]{0, 0, 0, 0, 0x90, 0x7e, 90, 0, 0x90, 0x7e};
        packet.put(stationary_tail, sizeof(stationary_tail));
        send(packet, 0, true);
    }

    void ping(int sequence)
    {
        packetbuf packet(32);
        putint(packet, N_PING);
        putint(packet, sequence);
        send(packet, 1);
    }

    void chat(int sequence)
    {
        packetbuf packet(32, ENET_PACKET_FLAG_RELIABLE);
        putint(packet, N_TEXT);
        char message[32];
        std::snprintf(message, sizeof(message), "trial %d", sequence);
        sendstring(message, packet);
        send(packet, 1);
    }

    int player = -1;
    int other_player = -1;
    bool welcomed = false;
    bool editing_map = false;
    bool editing_ready = false;
    int rejected_updates = 0;
    Samples *movement = nullptr;
    Samples *rtt = nullptr;
    Samples *reliable_events = nullptr;

private:
    void send(packetbuf &packet, enet_uint8 channel, bool snapshot = false)
    {
        auto *message = packet.finalize();
        const int result = snapshot ? cube_peer_send_snapshot(peer_, message) : cube_peer_send(peer_, channel, message);
        if (result != 0)
        {
            if (packet.packet->flags & ENET_PACKET_FLAG_RELIABLE)
                throw std::runtime_error("game transport rejected reliable data");
            ++rejected_updates;
        }
    }

    void intro()
    {
        packetbuf packet(32, ENET_PACKET_FLAG_RELIABLE);
        putint(packet, N_CONNECT);
        sendstring(name_, packet);
        putint(packet, 0);
        for (int i = 0; i < 3; ++i)
            sendstring("", packet);
        send(packet, 1);
    }

    void positions(ucharbuf &data)
    {
        while (data.remaining() && getint(data) == N_POS)
        {
            const int source = getuint(data);
            data.get();
            const int flags = getuint(data);
            int x = data.get();
            x |= int(data.get()) << 8;
            // Both trial clients always send the fixed short-coordinate layout.
            if (flags != 0 || data.remaining() < 10)
                return;
            data.subbuf(10);
            if (source == other_player)
            {
                if (x == warmup_sequence)
                    editing_ready = true;
                if (movement)
                    movement->received(x);
            }
        }
    }

    void messages(ucharbuf &data)
    {
        while (data.remaining())
        {
            switch (getint(data))
            {
            case N_SERVINFO:
                player = getint(data);
                if (getint(data) != PROTOCOL_VERSION)
                    throw std::runtime_error("Cube 2 game protocol version mismatch");
                intro();
                return;
            case N_WELCOME:
                welcomed = true;
                break;
            case N_MAPCHANGE:
            {
                char map[MAXSTRLEN];
                getstring(map, data);
                editing_map = getint(data) == edit_mode;
                getint(data);
                break;
            }
            case N_PONG:
            {
                const int sequence = getint(data);
                if (rtt)
                    rtt->received(sequence);
                break;
            }
            case N_CLIENT:
            {
                const int source = getint(data);
                const int size = getuint(data);
                if (size < 0 || size > data.remaining())
                    return;
                auto nested = data.subbuf(size);
                if (source != other_player || !reliable_events)
                    break;
                while (nested.remaining() && getint(nested) == N_TEXT)
                {
                    char text[MAXSTRLEN];
                    getstring(text, nested);
                    int sequence;
                    if (std::sscanf(text, "trial %d", &sequence) == 1)
                        reliable_events->received(sequence);
                }
                break;
            }
            default:
                return;
            }
        }
    }

    const char *name_;
    std::unique_ptr<ENetHost, decltype(&cube_host_destroy)> host_{nullptr, cube_host_destroy};
    ENetPeer *peer_ = nullptr;
};

template<class Condition>
void wait_until(Client &client, Condition ready)
{
    const auto deadline = Clock::now() + 8s;
    while (!ready() && Clock::now() < deadline)
        client.poll(5);
    if (!ready())
        throw std::runtime_error("timed out preparing the Cube 2 game session");
}

void run(const ENetAddress &address, int seconds)
{
    const auto joining = Clock::now();
    Client sender(address, "TrialSender");
    wait_until(sender, [&] { return sender.welcomed; });
    if (!sender.editing_map)
    {
        sender.select_map();
        wait_until(sender, [&] { return sender.editing_map; });
    }
    Client observer(address, "TrialObserver");
    wait_until(observer, [&] { return observer.welcomed; });
    const double setup_ms = std::chrono::duration<double, std::milli>(Clock::now() - joining).count();

    observer.other_player = sender.player;
    sender.other_player = observer.player;
    sender.edit();
    observer.edit();
    auto warmup_end = Clock::now() + 2s;
    while ((!sender.editing_ready || !observer.editing_ready) && Clock::now() < warmup_end)
    {
        sender.position(warmup_sequence);
        observer.position(warmup_sequence);
        const auto next_update = Clock::now() + 33ms;
        while (Clock::now() < next_update)
        {
            sender.poll(1);
            observer.poll(0);
        }
    }
    if (!sender.editing_ready || !observer.editing_ready)
        throw std::runtime_error("Cube 2 server did not relay both clients' positions");

    Samples movement(seconds * 30), reverse_movement(seconds * 30), rtt(seconds * 4), chat(seconds * 2);
    observer.movement = &movement;
    sender.movement = &reverse_movement;
    sender.rtt = &rtt;
    observer.reliable_events = &chat;
    sender.rejected_updates = observer.rejected_updates = 0;
    const auto start = Clock::now();
    const auto cpu_start = std::clock();
    int tick = 0, ping = 0, message = 0;
    while (Clock::now() < start + std::chrono::seconds(seconds) + 500ms)
    {
        const auto now = Clock::now();
        if (tick < seconds * 30 && now >= start + std::chrono::microseconds(tick * 1000000LL / 30))
        {
            movement.offered(tick);
            sender.position(tick);
            reverse_movement.offered(tick);
            observer.position(tick);
            ++tick;
        }
        if (ping < seconds * 4 && now >= start + 250ms * ping)
        {
            rtt.offered(ping);
            sender.ping(ping++);
        }
        if (message < seconds * 2 && now >= start + 500ms * message)
        {
            chat.offered(message);
            sender.chat(message++);
        }
        sender.poll(1);
        observer.poll(0);
    }
    const double cpu_ms = 1000.0 * (std::clock() - cpu_start) / CLOCKS_PER_SEC;

    if (tick != seconds * 30 || ping != seconds * 4 || message != seconds * 2)
        throw std::runtime_error("trial did not offer its full scheduled workload");
    std::printf("{\"setup_ms\":%.3f,\"client_cpu_ms\":%.3f,\"local_update_rejections\":%d,",
                setup_ms, cpu_ms, sender.rejected_updates + observer.rejected_updates);
    movement.print("movement");
    std::printf(",");
    reverse_movement.print("reverse_movement");
    std::printf(",");
    rtt.print("ping");
    std::printf(",");
    chat.print("chat");
    std::printf("}\n");
}
}

int main(int argc, char **argv)
{
    if (argc != 4)
    {
        std::fprintf(stderr, "usage: %s HOST PORT SECONDS\n", argv[0]);
        return 2;
    }
    if (enet_initialize() != 0)
        return 1;
    int status = 0;
    try
    {
        const int port = std::stoi(argv[2]), seconds = std::stoi(argv[3]);
        if (port < 1 || port > 65535 || seconds < 1 || seconds > 120)
            throw std::invalid_argument("port must be 1–65535 and seconds 1–120");
        ENetAddress address{0, static_cast<enet_uint16>(port)};
        if (enet_address_set_host_ip(&address, argv[1]) != 0)
            throw std::invalid_argument("host must be a numeric IPv4 address");
        run(address, seconds);
    }
    catch (const std::exception &error)
    {
        std::fprintf(stderr, "Cube 2 trial: %s\n", error.what());
        status = 1;
    }
    enet_deinitialize();
    return status;
}
