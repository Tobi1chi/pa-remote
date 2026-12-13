# 项目初始意图 (SEED)

pa-remote 是 DSH-OpenPA 的服务端远程接入与媒体边缘插件：彻底摆脱 Tailscale，以 P2P 优先（LAN 直连 → WebRTC ICE P2P → 零知识中继兜底）与全程端到端加密（Noise IK + SDP-over-Noise + DTLS-SRTP）统一承载移动端对话/审批控制面、远端 pa-browser 观看与租约接管、以及 pa-voice 低带宽实时音视频通话。
