#pragma once

#include <enet/enet.h>

ENetHost *cube_host_create(const ENetAddress *, size_t, size_t, enet_uint32, enet_uint32);
void cube_host_destroy(ENetHost *);
ENetPeer *cube_host_connect(ENetHost *, const ENetAddress *, size_t, enet_uint32);
int cube_host_check_events(ENetHost *, ENetEvent *);
int cube_host_service(ENetHost *, ENetEvent *, enet_uint32);
void cube_host_flush(ENetHost *);
void cube_host_bandwidth_limit(ENetHost *, enet_uint32, enet_uint32);
int cube_peer_send(ENetPeer *, enet_uint8, ENetPacket *);
int cube_peer_send_snapshot(ENetPeer *, ENetPacket *);
void cube_send_client_snapshot(ENetPacket *);
void cube_peer_disconnect(ENetPeer *, enet_uint32);
void cube_peer_reset(ENetPeer *);
void cube_peer_throttle_configure(ENetPeer *, enet_uint32, enet_uint32, enet_uint32);
