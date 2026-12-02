// Copyright 2026 Playwind. Patch layer L11 (merge self-heal).
//
// 全量同步（memberlist push/pull）自愈在线记录（评估 U1 第一步 / 台账 F38）。
//
// 背景：binary log 按「节点 → 已见过的最大版本」去重，gossip 乱序时先发后到的事件被当成重复丢掉；
// 之后「已见版本」已被后到的消息推到最新，全量同步的判断 `Version <= 已见版本` 也跳过 ⇒ 永久不自愈。
//
// 做法：只对**发送方自己的那一项**（stateNode.Node == state.Node）放宽为「版本相等也替换在线记录」。
// 安全性：发送方的快照版本号在遍历在线记录**之前**读取（peer.go LocalState），快照内容至少和该版本一样新。
// 只放宽发送方自身：快照里还带着它对第三方节点的视图，那份视图自己就可能丢过事件，放宽会把别人的丢失扩散过来。
// 只放宽在线记录：匹配 / 组队索引在同一分支里有 RemoveAll / Insert / SyncData，维持原判断。
package server

import "github.com/doublemo/nakama-kit/pb"

// selectMergeTargets 决定一份远端快照里，哪些节点的在线记录要整体替换（trackerNodes），
// 哪些节点的匹配 / 组队索引与版本号要更新（otherNodes）。
//   - 当前节点：都不收
//   - 版本严格更新：两边都收（与原逻辑一致）
//   - 发送方自身且版本相等：只收进 trackerNodes（L11 放宽）
//   - 其它：都不收
func selectMergeTargets(state *pb.State, currentNode string, seen func(node string) int64) (trackerNodes, otherNodes map[string]*pb.StateNode) {
	trackerNodes = make(map[string]*pb.StateNode)
	otherNodes = make(map[string]*pb.StateNode)
	for _, stateNode := range state.GetNodes() {
		node := stateNode.GetNode()
		if node == "" || node == currentNode {
			continue
		}
		v := seen(node)
		switch {
		case stateNode.GetVersion() > v:
			trackerNodes[node] = stateNode
			otherNodes[node] = stateNode
		case stateNode.GetVersion() == v && node == state.GetNode():
			trackerNodes[node] = stateNode
		}
	}
	return trackerNodes, otherNodes
}
