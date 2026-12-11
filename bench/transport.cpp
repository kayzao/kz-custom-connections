#include "transport.hpp"

#include <stdexcept>

namespace bench
{
std::unique_ptr<Transport> make_transport(std::string_view backend, const Address &local, bool server,
                                          const TlsFiles &tls)
{
    if (backend == "custom")
        return make_custom(local, server);
    if (backend == "tcp")
        return make_tcp(local, server);
#ifdef BENCH_HAVE_ENET
    if (backend == "enet")
        return make_enet(local, server);
#endif
#ifdef BENCH_HAVE_QUIC
    if (backend == "quic")
        return make_quic(local, server, tls);
#endif
#ifdef BENCH_HAVE_GNS
    if (backend == "gns")
        return make_gns(local, server);
#endif
    throw std::invalid_argument("unknown or disabled backend: " + std::string(backend));
}
}
