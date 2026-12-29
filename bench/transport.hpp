#pragma once

#include "connection.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace bench
{
using Bytes = std::vector<std::uint8_t>;
using PeerId = std::uint64_t;
using Clock = std::chrono::steady_clock;
using Milliseconds = std::chrono::milliseconds;
using namespace std::chrono_literals;

enum class Delivery { ReliableOrdered, UnreliableUnordered, UnreliableSequenced };
enum class EventType { Connected, Message, Disconnected };

struct Address
{
    std::string ip;
    std::uint16_t port;
};

struct Event
{
    EventType type;
    PeerId peer;
    Bytes bytes{};
    std::string reason{};
    std::optional<Address> remote{};
};

struct TransportInfo
{
    const char *name;
    const char *version;
    const char *fragmentation;
    const char *batching;
    bool encrypted;
    const char *send_policy = "library defaults";
    Delivery update_delivery = Delivery::UnreliableUnordered;
};

struct TlsFiles
{
    std::string certificate;
    std::string key;
    std::string trust;
};

/// Each adapter translates transport events into complete benchmark messages.
class Transport
{
public:
    virtual ~Transport() = default;
    virtual TransportInfo info() const = 0;
    virtual std::optional<std::uint16_t> bound_port() const { return std::nullopt; }
    virtual void connect(const Address &remote) = 0;
    virtual std::optional<Event> poll(Milliseconds wait) = 0;
    // True means accepted locally. The workload measures delivery separately.
    virtual bool send(PeerId peer, Delivery delivery, std::span<const std::uint8_t> bytes) = 0;
    virtual void close(PeerId peer) = 0;
    virtual bool enable_diagnostics(PeerId) { return false; }
    virtual PeerSendStatistics diagnostics(PeerId) { return {}; }
};

class TcpTransport : public Transport
{
public:
    virtual PeerId connect_peer(const Address &remote) = 0;
    virtual void finish(PeerId peer) = 0;
};

std::unique_ptr<Transport> make_transport(std::string_view backend, const Address &local, bool server,
                                          const TlsFiles &tls);
std::unique_ptr<Transport> make_custom(const Address &local, bool server);
std::unique_ptr<Transport> make_tcp(const Address &local, bool server);
std::unique_ptr<TcpTransport> make_tcp(const Address &local, bool server, std::size_t minimum_frame_size);
std::unique_ptr<Transport> make_enet(const Address &local, bool server);
std::unique_ptr<Transport> make_gns(const Address &local, bool server);
std::unique_ptr<Transport> make_quic(const Address &local, bool server, const TlsFiles &tls);
}
