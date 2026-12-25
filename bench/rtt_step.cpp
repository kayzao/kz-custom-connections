#include "recovery.hpp"

#include <array>
#include <iomanip>
#include <iostream>

using namespace transport;

namespace
{
double milliseconds(Duration duration)
{
    return std::chrono::duration<double, std::milli>{duration}.count();
}
}

int main()
{
    constexpr Number step_packet = 30;
    constexpr Number packet_count = 80;
    constexpr auto send_interval = 120ms;
    const auto start = Time{} + 1s;
    Recovery recovery;
    const ReceiveHistory receiver;

    std::cout << "send_ms,ack_ms,path_rtt_ms,ack_delay_ms,raw_rtt_ms,adjusted_rtt_ms,"
                 "smoothed_rtt_ms,rtt_variation_ms,base_pto_ms\n"
              << std::fixed << std::setprecision(6);

    for (Number pn = 0; pn < packet_count; ++pn)
    {
        const auto sent = start + send_interval * pn;
        const auto path_rtt = pn < step_packet ? 20ms : 80ms;
        // The immediate first ACK establishes the minimum before applying receiver hold time.
        const auto ack_delay = pn == 0 ? 0ms : 4ms;
        const auto arrived = sent + path_rtt / 2;
        const auto ack_sent = arrived + ack_delay;
        const auto ack_arrived = ack_sent + path_rtt / 2;
        const std::array acks{receiver.single_ack(pn, arrived, ack_sent)};

        recovery.on_sent({pn, sent, datagram_limit, {}, {}}, false);
        std::optional<Recovery::RttSample> sample;
        recovery.on_ack(acks, ack_arrived, &sample);
        if (!sample)
        {
            std::cerr << "No RTT sample for packet " << pn << '\n';
            return 1;
        }

        std::cout << milliseconds(sent - start) << ',' << milliseconds(ack_arrived - start) << ','
                  << milliseconds(path_rtt) << ',' << milliseconds(ack_delay) << ','
                  << milliseconds(sample->raw) << ',' << milliseconds(sample->adjusted) << ','
                  << milliseconds(sample->smoothed) << ',' << milliseconds(sample->variation) << ','
                  << milliseconds(sample->base_probe_timeout) << '\n';
    }
    return std::cout ? 0 : 1;
}
