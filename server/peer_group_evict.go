// Copyright 2026 Playwind. Patch layer L7 (group stream evict).
//
// 跨节点群组流驱逐（评估 U2）。
//
// 背景：KickGroupUsers / BanGroupUsers / LeaveGroup 只能对**本节点**的会话执行 UserLeave
// （stream_manager.go:94-96 遇到远端会话直接返回 ErrNodeNotFound）。被处理的人如果连在另一个节点，
// 他仍留在群聊流里：继续收消息、继续能发言，直到重连。
//
// 做法：三个入口在原有本地处理之后，按 userID 可靠广播一条 StreamUserLeave；
// 每个节点收到后只处理自己本地的会话。以 userID 为键，不依赖发起节点的 tracker 视图
// （该视图会因 U1 缺条目）。
//
// ⚠️ 新信封定义在 vendor/github.com/doublemo/nakama-kit/pb/peer.proto（字段号 901），
//    任何一次 `go mod vendor` 都会抹掉，见 patches/L7-group-stream-evict.patch。
package server

import (
	"fmt"

	"github.com/doublemo/nakama-kit/pb"
	"github.com/gofrs/uuid/v5"
	"go.uber.org/zap"
)

// evictLocalStreamUser 把 userID 在本节点（nodeName）上的所有会话从 stream 上摘掉，返回处理的条数。
// 直接从流的在线记录里过滤，不绕道通知流。本地 Untrack 会照常广播 UntrackPeer 给其它节点。
func evictLocalStreamUser(tracker Tracker, nodeName string, stream PresenceStream, userID uuid.UUID) int {
	count := 0
	for _, p := range tracker.ListByStream(stream, true, true) {
		if p.UserID != userID || p.ID.Node != nodeName {
			continue
		}
		tracker.Untrack(p.ID.SessionID, stream, userID)
		count++
	}
	return count
}

// broadcastStreamUserLeave 通知集群内其它节点：把这些用户从 stream 上摘掉。
// 单机模式（没有 peer）直接返回。只能传入**实际被处理**的用户（审查 H1：踢人部分失败时不能越权驱逐）。
func broadcastStreamUserLeave(logger *zap.Logger, router MessageRouter, stream PresenceStream, userIDs []uuid.UUID) {
	if len(userIDs) == 0 {
		return
	}
	peer, ok := router.GetPeer()
	if !ok || peer == nil {
		return
	}
	pbStream := presenceStream2PB(stream)
	for _, userID := range userIDs {
		peer.Broadcast(&pb.Peer_Envelope{Payload: &pb.Peer_Envelope_StreamUserLeave{StreamUserLeave: &pb.StreamUserLeave{
			Stream: pbStream,
			UserId: userID.String(),
		}}}, true)
	}
	logger.Debug("Broadcast stream user leave.", zap.Int("count", len(userIDs)), zap.Uint8("mode", stream.Mode), zap.String("subject", stream.Subject.String()))
}

// handleStreamUserLeave 是接收端：校验输入、只处理本地会话。畸形输入只记日志，绝不 panic ——
// peer 的消息处理 goroutine 里一次 panic 会让该节点永久停止处理集群消息（peer.go processIncoming）。
func handleStreamUserLeave(logger *zap.Logger, tracker Tracker, nodeName string, msg *pb.StreamUserLeave) (count int) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("Recovered from panic in stream user leave.", zap.Any("error", r))
			count = 0
		}
	}()
	if msg == nil || msg.GetStream() == nil {
		logger.Error("Invalid stream user leave: missing stream.")
		return 0
	}
	userID, err := uuid.FromString(msg.GetUserId())
	if err != nil {
		logger.Error("Invalid stream user leave: bad user id.", zap.String("user_id", msg.GetUserId()))
		return 0
	}
	stream := pb2PresenceStream(msg.GetStream())
	count = evictLocalStreamUser(tracker, nodeName, stream, userID)
	// Info：让生产能看到它在工作（审查 M7）。只有踢、封、退才会产生，量很小。
	logger.Info("Evicted user from stream on remote request.",
		zap.String("user_id", userID.String()), zap.String("stream", fmt.Sprintf("%d:%s", stream.Mode, stream.Subject)), zap.Int("count", count))
	return count
}

// keysOf 把 map 集合转成切片（kicked / banned 集合 → 广播列表）。
func keysOf(set map[uuid.UUID]struct{}) []uuid.UUID {
	out := make([]uuid.UUID, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	return out
}
