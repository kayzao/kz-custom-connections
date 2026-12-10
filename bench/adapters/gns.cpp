#include "transport.hpp"

#include <steam/steamnetworkingsockets.h>
#include <steam/isteamnetworkingutils.h>
#include <algorithm>
#include <array>
#include <deque>
#include <exception>
#include <stdexcept>
#include <thread>

namespace bench
{
namespace
{
constexpr auto minimum_send_rate = 1024; // Valve's lowest allowed bound in bytes per second.
constexpr auto maximum_send_rate = 256 * 1024 * 1024; // Leave the native estimator room on fast paths.

SteamNetworkingIPAddr ip(const Address &address)
{
    SteamNetworkingIPAddr result{};
    const auto ipv4 = Ipv4Address::parse(address.ip, address.port);
    if (ipv4.ip)
        result.SetIPv4(ipv4.ip, ipv4.port);
    else
        result.m_port = ipv4.port;
    return result;
}

class GnsRuntime
{
public:
    GnsRuntime()
    {
        SteamDatagramErrMsg error{};
        if (!GameNetworkingSockets_Init(nullptr, error))
            throw std::runtime_error(error);
    }
    ~GnsRuntime() { GameNetworkingSockets_Kill(); }
};

class Gns final : public Transport
{
public:
    Gns(const Address &local, bool server)
        : sockets_(SteamNetworkingSockets()), group_(sockets_->CreatePollGroup())
    {
        try
        {
            if (group_ == k_HSteamNetPollGroup_Invalid)
                throw std::runtime_error("could not create GNS poll group");
            if (server)
            {
                const auto options = connection_options();
                listener_ = sockets_->CreateListenSocketIP(ip(local), options.size(), options.data());
                if (listener_ == k_HSteamListenSocket_Invalid)
                    throw std::runtime_error("could not bind GNS listener");
            }
            else
            {
                // The direct-IP client API chooses its local UDP socket.
                if (local.ip != "0.0.0.0" || local.port != 0)
                    throw std::invalid_argument("GNS clients use an automatic local address and port");
            }
        }
        catch (...)
        {
            if (group_ != k_HSteamNetPollGroup_Invalid)
                sockets_->DestroyPollGroup(group_);
            throw;
        }
    }

    ~Gns() override
    {
        if (listener_ != k_HSteamListenSocket_Invalid)
            sockets_->CloseListenSocket(listener_);
        sockets_->DestroyPollGroup(group_);
    }

    TransportInfo info() const override
    {
        return {"gns", "1.5.1", "native reliable segmentation", "native batching with Nagle disabled", true,
                "two equally weighted lanes; send range 1024-268435456 bytes/s"};
    }

    void connect(const Address &remote) override
    {
        const auto options = connection_options();
        const auto peer = sockets_->ConnectByIPAddress(ip(remote), options.size(), options.data());
        if (peer == k_HSteamNetConnection_Invalid || !sockets_->SetConnectionPollGroup(peer, group_))
            throw std::runtime_error("could not start GNS connection");
    }

    std::optional<Event> poll(Milliseconds wait) override
    {
        const auto deadline = Clock::now() + wait;
        do
        {
            dispatch_callbacks();
            if (!events_.empty())
            {
                auto result = std::move(events_.front());
                events_.pop_front();
                return result;
            }
            SteamNetworkingMessage_t *raw = nullptr;
            if (sockets_->ReceiveMessagesOnPollGroup(group_, &raw, 1) == 1)
            {
                const auto release = [](SteamNetworkingMessage_t *message) { message->Release(); };
                const std::unique_ptr<SteamNetworkingMessage_t, decltype(release)> message(raw, release);
                const auto *first = static_cast<const std::uint8_t *>(message->m_pData);
                return Event{EventType::Message, message->m_conn, Bytes(first, first + message->m_cbSize)};
            }
            if (Clock::now() < deadline)
                std::this_thread::sleep_until(std::min(deadline, Clock::now() + 1ms));
        } while (Clock::now() < deadline);
        return std::nullopt;
    }

    bool send(PeerId peer, Delivery delivery, std::span<const std::uint8_t> bytes) override
    {
        const bool reliable = delivery == Delivery::ReliableOrdered;
        auto *message = SteamNetworkingUtils()->AllocateMessage(static_cast<int>(bytes.size()));
        if (!message)
            throw std::bad_alloc();
        std::copy(bytes.begin(), bytes.end(), static_cast<std::uint8_t *>(message->m_pData));
        message->m_conn = static_cast<HSteamNetConnection>(peer);
        message->m_nFlags = reliable ? k_nSteamNetworkingSend_ReliableNoNagle : k_nSteamNetworkingSend_UnreliableNoNagle;
        message->m_idxLane = reliable ? 0 : 1;
        int64 result = 0;
        sockets_->SendMessages(1, &message, &result, true); // GNS owns the message after this call.
        if (result > 0)
            return true;
        if (result == -k_EResultLimitExceeded || result == -k_EResultIgnored)
            return false;
        throw std::runtime_error("GNS send failed with result " + std::to_string(result));
    }

    void close(PeerId peer) override
    {
        sockets_->CloseConnection(static_cast<HSteamNetConnection>(peer), 0, nullptr, true);
        events_.push_back({EventType::Disconnected, peer});
    }

private:
    static std::array<SteamNetworkingConfigValue_t, 5> connection_options()
    {
        std::array<SteamNetworkingConfigValue_t, 5> options{};
        options[0].SetPtr(k_ESteamNetworkingConfig_Callback_ConnectionStatusChanged,
                          reinterpret_cast<void *>(&Gns::connection_status));
        // Use encrypted direct IP with self-signed identities, without Steam authentication.
        options[1].SetInt32(k_ESteamNetworkingConfig_IP_AllowWithoutAuth, 2);
        options[2].SetInt32(k_ESteamNetworkingConfig_Unencrypted, 0);
        options[3].SetInt32(k_ESteamNetworkingConfig_SendRateMin, minimum_send_rate);
        options[4].SetInt32(k_ESteamNetworkingConfig_SendRateMax, maximum_send_rate);
        return options;
    }

    void dispatch_callbacks()
    {
        // RunCallbacks dispatches on this thread. The C callback must never throw.
        active_ = this;
        sockets_->RunCallbacks();
        active_ = nullptr;
        if (callback_error_)
            std::rethrow_exception(callback_error_);
    }

    static void connection_status(SteamNetConnectionStatusChangedCallback_t *change) noexcept
    {
        if (!active_)
            return;
        try { active_->on_status(*change); }
        catch (...) { active_->callback_error_ = std::current_exception(); }
    }

    void on_status(const SteamNetConnectionStatusChangedCallback_t &change)
    {
        const auto peer = change.m_hConn;
        switch (change.m_info.m_eState)
        {
        case k_ESteamNetworkingConnectionState_Connecting:
            if (change.m_info.m_hListenSocket != k_HSteamListenSocket_Invalid &&
                (sockets_->AcceptConnection(peer) != k_EResultOK ||
                 !sockets_->SetConnectionPollGroup(peer, group_)))
                sockets_->CloseConnection(peer, 0, "could not accept connection", false);
            break;
        case k_ESteamNetworkingConnectionState_Connected:
            if (sockets_->ConfigureConnectionLanes(peer, 2, nullptr, nullptr) != k_EResultOK)
            {
                sockets_->CloseConnection(peer, 0, "could not configure benchmark lanes", false);
                events_.push_back({EventType::Disconnected, peer, {}, "could not configure GNS lanes"});
                break;
            }
            events_.push_back({EventType::Connected, peer});
            break;
        case k_ESteamNetworkingConnectionState_ClosedByPeer:
        case k_ESteamNetworkingConnectionState_ProblemDetectedLocally:
            sockets_->CloseConnection(peer, 0, nullptr, false);
            events_.push_back({EventType::Disconnected, peer, {}, change.m_info.m_szEndDebug});
            break;
        default:
            break;
        }
    }

    static inline thread_local Gns *active_ = nullptr;
    GnsRuntime runtime_;
    ISteamNetworkingSockets *sockets_;
    HSteamNetPollGroup group_;
    HSteamListenSocket listener_ = k_HSteamListenSocket_Invalid;
    std::exception_ptr callback_error_;
    std::deque<Event> events_;
};
}

std::unique_ptr<Transport> make_gns(const Address &local, bool server)
{
    return std::make_unique<Gns>(local, server);
}
}
