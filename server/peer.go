package server

import (
	"context"
	"database/sql"
	"errors"
	"math"
	coreruntime "runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"maps"

	"github.com/doublemo/nakama-common/api"
	"github.com/doublemo/nakama-common/rtapi"
	"github.com/doublemo/nakama-common/runtime"
	"github.com/doublemo/nakama-kit/kit"
	"github.com/doublemo/nakama-kit/pb"
	"github.com/doublemo/nakama-plus/v3/internal/worker"
	"github.com/gofrs/uuid/v5"
	"github.com/hashicorp/memberlist"
	clientv3 "go.etcd.io/etcd/client/v3"
	uberatomic "go.uber.org/atomic"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	PeerMsg_NOTIFY = iota
	PeerMsg_REMOTESTATE
	PeerMsg_REMOTESTATEJOIN
)

type (
	Peer interface {
		memberlist.Delegate
		memberlist.EventDelegate
		memberlist.AliveDelegate
		memberlist.ConflictDelegate
		memberlist.MergeDelegate
		memberlist.PingDelegate
		Shutdown()
		Join(members ...string) (int, error)
		Local() Endpoint
		NumMembers() int
		Member(name string) (Endpoint, bool)
		Members() []Endpoint
		Broadcast(msg *pb.Peer_Envelope, reliable bool)
		BinaryLogBroadcast(b *pb.BinaryLog, toQueue bool)
		Send(endpoint Endpoint, msg *pb.Peer_Envelope, reliable bool) error
		Request(ctx context.Context, endpoint Endpoint, msg *pb.Peer_Envelope) (*pb.Peer_Envelope, error)
		GetServiceRegistry() kit.ServiceRegistry
		MatchmakerAdd(extract *pb.MatchmakerExtract)
		MatchmakerRemoveSession(sessionID, ticket string)
		MatchmakerRemoveSessionAll(sessionID string)
		MatchmakerRemoveParty(partyID, ticket string)
		MatchmakerRemovePartyAll(partyID string)
		MatchmakerRemoveAll(node string)
		MatchmakerRemove(tickets []string)
		PartyCreate(entry *PartyIndexEntry)
		PartyClose(id string)
		LeaderboardCreate(leaderboard *Leaderboard, created bool)
		LeaderboardInsert(id string, authoritative bool, sortOrder, operator int, resetSchedule, metadata string, createTime int64, enableRanks bool)
		LeaderboardRemove(id string)
		LeaderboardCreateTournament(leaderboard *Leaderboard, created bool)
		LeaderboardInsertTournament(leaderboard *Leaderboard)
		LeaderboardRankCreate(leaderboardId string, sortOrder int, score, subscore int64, generation int32, expiryUnix int64, ownerID uuid.UUID, enable bool)
		LeaderboardRankDelete(items ...*pb.Leaderboard_Rank_Item)
		ToClient(envelope *rtapi.Envelope, recipients []*pb.Recipienter)
		InvokeMS(ctx context.Context, in *api.AnyRequest) (*api.AnyResponseWriter, error)
		SendMS(ctx context.Context, in *api.AnyRequest) error
		Event(ctx context.Context, in *api.AnyRequest, names ...string) error
		Leader() bool
		AllowLeader() bool
		GetCacher() *PeerCacher
	}

	peerMsg struct {
		msgType int
		data    []byte
	}

	binaryLogMsg struct {
		toQueue bool
		msg     *pb.BinaryLog
	}

	LocalPeer struct {
		ctx                    context.Context
		ctxCancelFn            context.CancelFunc
		logger                 *zap.Logger
		config                 *PeerConfig
		runtimeConfig          *RuntimeConfig
		memberlist             *memberlist.Memberlist
		transmitLimitedQueue   *memberlist.TransmitLimitedQueue
		members                *MapOf[string, Endpoint]
		endpoint               Endpoint
		serviceRegistry        kit.ServiceRegistry
		etcdClient             *kit.EtcdClientV3
		leader                 *PeerLeader
		registrar              *peerRegistrar       // playwind L14：etcd 注册自愈
		senders                *peerSenders         // playwind L15：直发日志按目标节点的发送队列
		svcMu                  sync.Mutex           // playwind L14：串行化 onServiceUpdate / 对账
		pendingRemoval         map[string]time.Time // playwind L14 R2：role/name → 首次发现从 etcd 消失的时刻
		leaderboardSyncCh      chan struct{}        // playwind L17：建榜消息被跳过时唤醒补榜
		memberlistMissing      map[string]time.Time // playwind L14 ⑤：在注册表但不在 memberlist 的首次发现时刻
		membershipMismatchAt   time.Time            // playwind L14 ⑧：两套成员集合开始不一致的时刻
		lastServicesSig        string               // playwind L14：上次记 Info 时的节点集合
		runtime                *Runtime
		metrics                Metrics
		sessionRegistry        SessionRegistry
		messageRouter          MessageRouter
		tracker                Tracker
		matchRegistry          MatchRegistry
		matchmaker             Matchmaker
		partyRegistry          PartyRegistry
		leaderboardCache       LeaderboardCache
		leaderboardRankCache   LeaderboardRankCache
		leaderboardScheduler   LeaderboardScheduler
		binaryLog              BinaryLog
		inbox                  *PeerInbox
		cacher                 *PeerCacher
		msgChan                chan *peerMsg
		binaryLogBroadcastChan chan *binaryLogMsg
		binaryLogDropped       atomic.Int64 // playwind L12：发送队列满被丢弃的累计数
		incomingDropped        atomic.Int64 // playwind L15：接收入口满被丢弃的累计数
		incomingDropWarnAt     atomic.Int64 // playwind L15：上次 Warn 的 unix 秒
		binaryLogSkipped       atomic.Int64 // playwind L15：乱序到达被跳过的日志累计数
		binaryLogSkipWarnAt    atomic.Int64 // playwind L15：上次 Warn 的 unix 秒
		wk                     *worker.WorkerPool
		protojsonMarshaler     *protojson.MarshalOptions
		protojsonUnmarshaler   *protojson.UnmarshalOptions
		db                     *sql.DB
		partyIndexOffset       *uberatomic.Int64
		createTime             time.Time

		once sync.Once
		sync.Mutex
	}
)

func NewLocalPeer(db *sql.DB, logger *zap.Logger, name string, metadata map[string]string, runtime *Runtime, metrics Metrics, sessionRegistry SessionRegistry, tracker Tracker, messageRouter MessageRouter, matchRegistry MatchRegistry, matchmaker Matchmaker, partyRegistry PartyRegistry, leaderboardCache LeaderboardCache, leaderboardRankCache LeaderboardRankCache, leaderboardScheduler LeaderboardScheduler, protojsonMarshaler *protojson.MarshalOptions, protojsonUnmarshaler *protojson.UnmarshalOptions, config Config, createTime time.Time) Peer {
	ctx, ctxCancelFn := context.WithCancel(context.Background())
	if metadata == nil {
		metadata = make(map[string]string)
	}
	c := config.GetCluster()
	endpoint := NewPeerEndpont(name, metadata, int32(pb.NodeMeta_OK), c.Weight, c.Balancer, false, protojsonMarshaler)
	s := &LocalPeer{
		ctx:                    ctx,
		ctxCancelFn:            ctxCancelFn,
		config:                 c,
		runtimeConfig:          config.GetRuntime(),
		logger:                 logger,
		members:                &MapOf[string, Endpoint]{},
		endpoint:               endpoint,
		serviceRegistry:        kit.NewLocalServiceRegistry(ctx, logger, name),
		metrics:                metrics,
		sessionRegistry:        sessionRegistry,
		matchRegistry:          matchRegistry,
		matchmaker:             matchmaker,
		partyRegistry:          partyRegistry,
		tracker:                tracker,
		leaderboardCache:       leaderboardCache,
		leaderboardRankCache:   leaderboardRankCache,
		leaderboardScheduler:   leaderboardScheduler,
		inbox:                  NewPeerInbox(),
		msgChan:                make(chan *peerMsg, c.BroadcastQueueSize),
		binaryLogBroadcastChan: make(chan *binaryLogMsg, c.binaryLogQueueSize()), // playwind L12
		wk:                     worker.New(128),
		messageRouter:          messageRouter,
		protojsonMarshaler:     protojsonMarshaler,
		protojsonUnmarshaler:   protojsonUnmarshaler,
		db:                     db,
		runtime:                runtime,
		partyIndexOffset:       uberatomic.NewInt64(0),
		createTime:             createTime,
		pendingRemoval:         make(map[string]time.Time),
		leaderboardSyncCh:      make(chan struct{}, 1), // playwind L17
		memberlistMissing:      make(map[string]time.Time),
	}

	cfg := toMemberlistConfig(s, name, c)
	m, err := memberlist.Create(cfg)
	if err != nil {
		logger.Fatal("Failed to create memberlist", zap.Error(err))
	}

	s.endpoint.BindMemberlistNode(m.LocalNode())
	s.memberlist = m
	s.senders = newPeerSenders(logger, c.peerSendQueueSize(), func(name string, msg []byte) (bool, error) {
		ep, ok := s.members.Load(name)
		if !ok {
			return false, nil
		}
		return true, s.memberlist.SendReliable(ep.MemberlistNode(), msg)
	})
	s.binaryLog = NewLocalBinaryLog(logger, name)

	s.transmitLimitedQueue = &memberlist.TransmitLimitedQueue{
		NumNodes: func() int {
			return m.NumMembers()
		},
		// playwind L15：用 toMemberlistConfig 算好的值（未配置 = memberlist 默认 4）；原来取配置原值，默认 0 ⇒ 每条只发一次
		RetransmitMult: c.retransmitMult(),
	}

	if c.Etcd != nil && len(c.Etcd.Endpoints) > 0 {
		s.etcdClient = kit.NewEtcdClientV3(context.Background(), logger, c.Etcd)
		s.cacher = NewPeerCacher(logger, s.etcdClient.GetClient(), name, c.Cache)
	}

	// Process incoming
	go s.processIncoming()
	go s.processBinaryLogBroadcast()
	return s
}

// when broadcasting an alive message. It's length is limited to
// the given byte size. This metadata is available in the Node structure.
func (s *LocalPeer) NodeMeta(limit int) []byte {
	bytes, err := s.endpoint.MarshalProtoBuffer()
	if err != nil {
		s.logger.Fatal("failed to marshal NodeMeta ", zap.Error(err))
	}
	return bytes
}

// NotifyMsg is called when a user-data message is received.
// Care should be taken that this method does not block, since doing
// so would block the entire UDP packet receive loop. Additionally, the byte
// slice may be modified after the call returns, so it should be copied if needed
func (s *LocalPeer) NotifyMsg(msg []byte) {
	if len(msg) == 0 {
		s.logger.Debug("Received empty message, ignoring")
		return
	}

	// Copy message data to prevent modification after return
	msgCopy := make([]byte, len(msg))
	copy(msgCopy, msg)

	select {
	case s.msgChan <- &peerMsg{msgType: PeerMsg_NOTIFY, data: msgCopy}:
		// Message queued successfully
	default:
		// playwind L15：直发后每个节点要收下所有对端的全部日志，这里满了会丢；累计计数、每分钟最多一条 Warn
		dropped := s.incomingDropped.Add(1)
		now := time.Now().Unix()
		if prev := s.incomingDropWarnAt.Load(); now-prev >= 60 && s.incomingDropWarnAt.CompareAndSwap(prev, now) {
			s.logger.Warn("Message incoming queue full, dropping message",
				zap.Int("queue_size", cap(s.msgChan)),
				zap.Int("message_size", len(msg)),
				zap.Int64("dropped_total", dropped))
		}
	}
}

// GetBroadcasts is called when user data messages can be broadcast.
// It can return a list of buffers to send. Each buffer should assume an
// overhead as provided with a limit on the total byte size allowed.
// The total byte size of the resulting data to send must not exceed
// the limit. Care should be taken that this method does not block,
// since doing so would block the entire UDP packet receive loop.
func (s *LocalPeer) GetBroadcasts(overhead, limit int) [][]byte {
	broadcasts := s.transmitLimitedQueue.GetBroadcasts(overhead, limit)
	size := len(broadcasts)
	if size < 1 {
		return nil
	}

	sorted := make([][]byte, size)
	for i := 0; i < size; i++ {
		sorted[i] = broadcasts[size-(i+1)]
	}
	return sorted
}

// LocalState is used for a TCP Push/Pull. This is sent to
// the remote side in addition to the membership information. ALogger
// data can be sent here. See MergeRemoteState as well. The `join`
// boolean indicates this is for a join instead of a push/pull.
func (s *LocalPeer) LocalState(join bool) []byte {
	state := &pb.State{
		Node:  s.endpoint.Name(),
		Nodes: make([]*pb.StateNode, 0),
	}

	nodesMap := make(map[string]int)
	state.Nodes = append(state.Nodes, &pb.StateNode{
		Node:            s.endpoint.Name(),
		Version:         s.binaryLog.GetVersion(),
		Presences:       make([]*pb.Presence, 0),
		Matchmaker:      make([]*pb.MatchmakerExtract, 0),
		PartyIndexEntry: make([]*pb.Party_IndexEntry, 0),
	})
	nodesMap[s.endpoint.Name()] = 0
	presencesMap := make(map[uuid.UUID]int)
	s.tracker.Range(func(sessionID uuid.UUID, presences []*Presence) bool {
		for _, presence := range presences {
			presenceStream := &pb.PresenceStream{
				Mode:       uint32(presence.Stream.Mode),
				Subject:    presence.Stream.Subject.String(),
				Subcontext: presence.Stream.Subcontext.String(),
				Label:      presence.Stream.Label,
			}

			presenceMeta := &pb.PresenceMeta{
				SessionFormat: uint32(presence.Meta.Format),
				Hidden:        presence.Meta.Hidden,
				Persistence:   presence.Meta.Persistence,
				Username:      presence.Meta.Username,
				Status:        presence.Meta.Status,
				Reason:        atomic.LoadUint32(&presence.Meta.Reason),
			}

			nodeIdx, ok := nodesMap[presence.GetNodeId()]
			if !ok {
				state.Nodes = append(state.Nodes, &pb.StateNode{
					Node:       presence.GetNodeId(),
					Version:    s.binaryLog.GetVersionByNode(presence.GetNodeId()),
					Presences:  make([]*pb.Presence, 0),
					Matchmaker: make([]*pb.MatchmakerExtract, 0),
				})
				nodeIdx = len(state.Nodes) - 1
				nodesMap[presence.GetNodeId()] = nodeIdx
			}

			idx, ok := presencesMap[presence.ID.SessionID]
			if ok {
				state.Nodes[nodeIdx].Presences[idx].Stream = append(state.Nodes[nodeIdx].Presences[idx].Stream, presenceStream)
				state.Nodes[nodeIdx].Presences[idx].Meta = append(state.Nodes[nodeIdx].Presences[idx].Meta, presenceMeta)
				continue
			}

			p := &pb.Presence{
				SessionID: presence.GetSessionId(),
				UserID:    presence.GetUserId(),
				Stream:    []*pb.PresenceStream{presenceStream},
				Meta:      []*pb.PresenceMeta{presenceMeta},
				Node:      presence.GetNodeId(),
			}
			state.Nodes[nodeIdx].Presences = append(state.Nodes[nodeIdx].Presences, p)
			presencesMap[presence.ID.SessionID] = len(state.Nodes[nodeIdx].Presences) - 1
		}
		return true
	})

	for _, extract := range s.matchmaker.Extract() {
		state.Nodes[0].Matchmaker = append(state.Nodes[0].Matchmaker, matchmakerExtract2pb(extract))
	}

	if partyIndexs, err := s.partyRegistry.Extract(s.ctx, int(s.partyIndexOffset.Load()), 10000); err != nil {
		s.logger.Warn("Failed to get party index", zap.Error(err))
		s.partyIndexOffset.Store(0)
	} else {
		for _, index := range partyIndexs {
			state.Nodes[0].PartyIndexEntry = append(state.Nodes[0].PartyIndexEntry, partyIndex2pb(index))
		}

		indexSize := len(partyIndexs)
		if indexSize == 0 {
			s.partyIndexOffset.Store(0)
		} else {
			s.partyIndexOffset.Store(int64(indexSize) + 10000)
		}
	}

	bytes, err := proto.Marshal(state)
	if err != nil {
		s.logger.Warn("Failed to marshal LocalState", zap.Error(err))
		return nil
	}
	return bytes
}

// MergeRemoteState is invoked after a TCP Push/Pull. This is the
// state received from the remote side and is the result of the
// remote side's LocalState call. The 'join'
// boolean indicates this is for a join instead of a push/pull.
func (s *LocalPeer) MergeRemoteState(buf []byte, join bool) {
	if len(buf) == 0 {
		s.logger.Debug("Received empty remote state, ignoring")
		return
	}

	// Copy buffer to prevent modification after return
	bufCopy := make([]byte, len(buf))
	copy(bufCopy, buf)

	msgType := PeerMsg_REMOTESTATE
	if join {
		msgType = PeerMsg_REMOTESTATEJOIN
	}

	select {
	case s.msgChan <- &peerMsg{msgType: msgType, data: bufCopy}:
		// State queued successfully
	default:
		s.logger.Warn("Remote state queue full, dropping state merge",
			zap.Bool("is_join", join),
			zap.Int("state_size", len(buf)),
			zap.Int("queue_size", cap(s.msgChan)))
	}
}

// AckPayload is invoked when an ack is being sent; the returned bytes will be appended to the ack
func (s *LocalPeer) AckPayload() []byte {
	status := &pb.Status{
		Name:           s.endpoint.Name(),
		Health:         0,
		SessionCount:   int32(s.sessionRegistry.Count()),
		PresenceCount:  int32(s.tracker.Count()),
		MatchCount:     0,
		GoroutineCount: int32(coreruntime.NumGoroutine()),
		AvgLatencyMs:   math.Floor(s.metrics.SnapshotLatencyMs()*100) / 100,
		AvgRateSec:     math.Floor(s.metrics.SnapshotRateSec()*100) / 100,
		AvgInputKbs:    math.Floor(s.metrics.SnapshotRecvKbSec()*100) / 100,
		AvgOutputKbs:   math.Floor(s.metrics.SnapshotSentKbSec()*100) / 100,
		PartyCount:     int32(s.partyRegistry.Count()),
		CreateTime:     timestamppb.New(s.createTime),
	}
	bytes, _ := proto.Marshal(status)
	return bytes
}

// NotifyPing is invoked when an ack for a ping is received
func (s *LocalPeer) NotifyPingComplete(other *memberlist.Node, rtt time.Duration, payload []byte) {
	endpoint, ok := s.members.Load(other.Name)
	if !ok || endpoint == nil || other.Name == s.endpoint.Name() {
		return
	}

	endpoint.PingRTT(rtt)
	if rtt.Milliseconds() > 500 {
		s.logger.Warn("ping too slow", zap.Duration("rtt", rtt), zap.String("name", other.Name), zap.String("address", other.Address()))
	}

	if size := len(payload); size < 1 {
		return
	}

	var status pb.Status
	if err := proto.Unmarshal(payload, &status); err != nil {
		s.logger.Error("Failed to unmarshal payload", zap.Error(err))
		return
	}
	endpoint.UpdateState(&status)
}

// NotifyJoin is invoked when a node is detected to have joined.
// The Node argument must not be modified.
func (s *LocalPeer) NotifyJoin(node *memberlist.Node) {
	if node.Name == s.endpoint.Name() {
		return
	}

	if len(node.Meta) == 0 {
		s.logger.Warn("Node joined with empty metadata", zap.String("node", node.Name))
		return
	}

	var md pb.NodeMeta
	if err := proto.Unmarshal(node.Meta, &md); err != nil {
		s.logger.Warn("Failed to unmarshal node metadata",
			zap.Error(err),
			zap.String("node", node.Name),
			zap.String("address", node.Address()),
			zap.Int("meta_size", len(node.Meta)))
		return
	}

	endpoint := NewPeerEndpont(md.GetName(), md.GetVars(), int32(md.GetStatus()), md.GetWeight(), int32(md.GetBalancer()), md.GetLeader(), s.protojsonMarshaler, node)
	s.members.Store(node.Name, endpoint)

	s.logger.Info("Node joined cluster",
		zap.String("node", md.GetName()),
		zap.String("address", node.Address()),
		zap.Int32("status", int32(md.GetStatus())),
		zap.Int32("weight", md.GetWeight()),
		zap.Bool("leader", md.GetLeader()))
}

// NotifyLeave is invoked when a node is detected to have left.
// The Node argument must not be modified.
func (s *LocalPeer) NotifyLeave(node *memberlist.Node) {
	if node.Name == s.endpoint.Name() {
		return
	}

	// Remove from members first
	endpoint, existed := s.members.LoadAndDelete(node.Name)
	if !existed {
		s.logger.Debug("Node leave notification for unknown node", zap.String("node", node.Name))
		return
	}

	s.logger.Info("Node left cluster",
		zap.String("node", endpoint.Name()),
		zap.String("address", node.Address()))

	// playwind L15：关掉发给它的队列
	if s.senders != nil {
		s.senders.closeNode(node.Name)
	}

	// Clean up resources asynchronously to avoid blocking
	if !s.wk.Stopped() {
		s.wk.Submit(func() {
			defer func() {
				if r := recover(); r != nil {
					s.logger.Error("Panic during node cleanup",
						zap.String("node", node.Name),
						zap.Any("error", r))
				}
			}()

			// Clean up tracking data
			nodeMap := map[string]bool{node.Name: true}
			s.tracker.ClearTrackByNode(nodeMap)
			s.matchmaker.RemoveAll(nodeMap)

			// Clean up party registry
			if partyReg, ok := s.partyRegistry.(*LocalPartyRegistry); ok {
				partyReg.deleteAllFromNodeOptimized(s.ctx, node.Name)
			}

			s.logger.Debug("Completed cleanup for departed node",
				zap.String("node", node.Name),
				zap.Int("remaining_members", s.NumMembers()))
		})
	} else {
		s.logger.Warn("Worker pool stopped, skipping node cleanup", zap.String("node", node.Name))
	}
}

// NotifyUpdate is invoked when a node is detected to have
// updated, usually involving the meta data. The Node argument
// must not be modified.
func (s *LocalPeer) NotifyUpdate(node *memberlist.Node) {
	var md pb.NodeMeta
	if err := proto.Unmarshal(node.Meta, &md); err != nil {
		s.logger.Warn("Failed to unmarshal meta", zap.Error(err), zap.String("name", node.Name))
		return
	}

	s.members.Store(node.Name, NewPeerEndpont(md.GetName(), md.GetVars(), int32(md.GetStatus()), md.GetWeight(), int32(md.GetBalancer()), md.GetLeader(), s.protojsonMarshaler, node))
	s.logger.Debug("NotifyUpdate", zap.String("name", md.GetName()))
}

// NotifyAlive implements the memberlist.AliveDelegate interface.
func (s *LocalPeer) NotifyAlive(node *memberlist.Node) error {
	return nil
}

// NotifyConflict is invoked when a name conflict is detected
func (s *LocalPeer) NotifyConflict(existing, other *memberlist.Node) {
	if other.Name == s.endpoint.Name() {
		s.logger.Warn("NotifyConflict", zap.String("existing", existing.Name+"/"+existing.Address()), zap.String("other", other.Name+"/"+existing.Address()))
	}
}

// NotifyMerge is invoked when a merge could take place.
// Provides a list of the nodes known by the peer. If
// the return value is non-nil, the merge is canceled.
func (s *LocalPeer) NotifyMerge(peers []*memberlist.Node) error {
	return nil
}

func (s *LocalPeer) Shutdown() {
	s.once.Do(func() {
		if s.ctxCancelFn == nil {
			return
		}

		s.logger.Info("Starting peer shutdown", zap.String("node", s.endpoint.Name()))

		defer func() {
			if r := recover(); r != nil {
				s.logger.Error("Panic during shutdown", zap.Any("error", r))
			}
			s.logger.Info("Peer shutdown complete",
				zap.String("node", s.endpoint.Name()),
				zap.Int("numMembers", s.memberlist.NumMembers()))
		}()

		// playwind L14 ⑦：先停注册组件（之后 leader 的元数据更新、重新注册都是空操作，不会把键写回来），
		// 它会在超时内删键、撤销租约；再停 leader。etcd 不可达时整体最多等 5 秒，不阻塞 memberlist.Leave。
		if s.registrar != nil {
			s.logger.Debug("Deregistering from etcd")
			s.registrar.Stop(5 * time.Second)
		}

		if s.leader != nil {
			s.logger.Debug("Stopping leader election")
			s.leader.Stop()
		}

		// playwind L15：停止直发队列（不等待在途发送）
		if s.senders != nil {
			s.senders.closeAll()
		}

		// Shutdown service registry
		s.logger.Debug("Shutting down service registry")
		s.serviceRegistry.Shutdown()

		// Leave cluster gracefully
		s.logger.Debug("Leaving cluster")
		leaveTimeout := 15 * time.Second
		if err := s.memberlist.Leave(leaveTimeout); err != nil {
			s.logger.Warn("Failed to leave cluster gracefully",
				zap.Error(err),
				zap.Duration("timeout", leaveTimeout))
		}

		// Shutdown memberlist with timeout
		s.logger.Debug("Shutting down memberlist")
		shutdownTimeout := 10 * time.Second
		timeoutCtx, timeoutCancel := context.WithTimeout(s.ctx, shutdownTimeout)

		shutdownDone := make(chan error, 1)
		go func() {
			defer timeoutCancel()
			shutdownDone <- s.memberlist.Shutdown()
		}()

		select {
		case err := <-shutdownDone:
			if err != nil {
				s.logger.Error("Failed to shutdown memberlist", zap.Error(err))
			}
		case <-timeoutCtx.Done():
			if errors.Is(timeoutCtx.Err(), context.DeadlineExceeded) {
				s.logger.Warn("Memberlist shutdown timed out",
					zap.Duration("timeout", shutdownTimeout))
			}
		}

		// Stop worker pool
		s.wk.StopWait()

		// Cancel context last
		s.ctxCancelFn()
	})
}

func (s *LocalPeer) Join(members ...string) (int, error) {
	if s.etcdClient != nil {
		// playwind L14 ①：server 侧自管注册（租约丢失自动重新注册），不再用 kit 的一次性 Register。
		s.registrar = newPeerRegistrar(s.logger, newEtcdRegistrationBackend(s.etcdClient.GetClient()),
			s.etcdClient.Key(s.endpoint.Name()), func() (string, error) {
				md, err := s.endpoint.MarshalJSON()
				return string(md), err
			})
		if err := s.registrar.Start(s.ctx); err != nil {
			s.logger.Fatal("Failed to register service", zap.Error(err))
		}

		if s.config.LeaderElection {
			leader, err := NewPeerLeader(s.ctx, s.logger, s.etcdClient, s.registrar.MetadataChanged)
			if err != nil {
				s.logger.Fatal("Failed to create PeerLeader", zap.Error(err))
			}
			leader.Run(s.endpoint, s.memberlist)
			s.leader = leader
		}

		s.onServiceUpdate()
		m, ok := s.serviceRegistry.Get(kit.SERVICE_NAME)
		if ok {
			members = make([]string, 0)
			for _, v := range m.GetClients() {
				members = append(members, v.Addr())
			}
		}
		go s.processWatch()
		go s.processClusterReconcile()
	}

	n, err := s.memberlist.Join(members)
	if err != nil {
		return 0, err
	}

	return n, nil
}

// RegistrationHealthy：playwind L14 R1。本节点的 etcd 注册是否可信；未接 etcd 时恒为 true。
// 排行榜调度器据此决定本节点能否执行回调（见 leaderboard_scheduler.go installCanRun）。
func (s *LocalPeer) RegistrationHealthy() bool {
	if s.registrar == nil {
		return true
	}
	return s.registrar.Healthy()
}

// registrationHealthReporter 由 installCanRun 以可选接口方式使用（不扩 Peer 接口，避免改动全部实现）。
type registrationHealthReporter interface {
	RegistrationHealthy() bool
}

var _ registrationHealthReporter = (*LocalPeer)(nil)

func (s *LocalPeer) Leader() bool {
	return s.endpoint.Leader()
}

func (s *LocalPeer) AllowLeader() bool {
	return s.leader != nil
}

func (s *LocalPeer) Local() Endpoint {
	return s.endpoint
}

func (s *LocalPeer) NumMembers() int {
	return s.memberlist.NumMembers()
}

func (s *LocalPeer) Member(name string) (Endpoint, bool) {
	m, ok := s.members.Load(name)
	return m, ok
}

func (s *LocalPeer) Members() []Endpoint {
	endpoint := make([]Endpoint, 0)
	s.members.Range(func(key string, value Endpoint) bool {
		endpoint = append(endpoint, value)
		return true
	})
	return endpoint
}

func (s *LocalPeer) GetServiceRegistry() kit.ServiceRegistry {
	return s.serviceRegistry
}

func (s *LocalPeer) Broadcast(msg *pb.Peer_Envelope, reliable bool) {
	if msg == nil {
		s.logger.Warn("Attempted to broadcast nil message")
		return
	}

	request := &pb.Frame{
		Id:        uuid.Must(uuid.NewV4()).String(),
		Node:      s.endpoint.Name(),
		Timestamp: timestamppb.New(time.Now().UTC()),
		Payload:   &pb.Frame_Envelope{Envelope: msg},
	}

	if msg.Cid == "" {
		msg.Cid = "REQ"
	}

	b, err := proto.Marshal(request)
	if err != nil {
		s.logger.Error("Failed to marshal broadcast message", zap.Error(err))
		return
	}

	// Track broadcast metrics
	broadcastSize := int64(len(b))
	memberCount := 0
	failedCount := 0

	s.members.Range(func(key string, value Endpoint) bool {
		if value.Name() == s.endpoint.Name() {
			return true
		}

		memberCount++
		var sendErr error
		if !reliable {
			sendErr = s.memberlist.SendBestEffort(value.MemberlistNode(), b)
		} else {
			sendErr = s.memberlist.SendReliable(value.MemberlistNode(), b)
		}

		if sendErr != nil {
			failedCount++
			s.logger.Error("Failed to send broadcast to node",
				zap.String("node", key),
				zap.String("address", value.MemberlistNode().Address()),
				zap.Bool("reliable", reliable),
				zap.Error(sendErr))
		}
		return true
	})

	if failedCount > 0 {
		s.logger.Warn("Broadcast completed with failures",
			zap.Int("total_members", memberCount),
			zap.Int("failed_sends", failedCount),
			zap.Int64("message_size", broadcastSize))
	}
}

func (s *LocalPeer) Send(endpoint Endpoint, msg *pb.Peer_Envelope, reliable bool) error {
	request := &pb.Frame{
		Id:        uuid.Must(uuid.NewV4()).String(),
		Node:      s.endpoint.Name(),
		Timestamp: timestamppb.New(time.Now().UTC()),
		Payload:   &pb.Frame_Envelope{Envelope: msg},
	}

	b, err := proto.Marshal(request)
	if err != nil {
		return err
	}

	//s.metrics.PeerSent(int64(len(b)))
	if !reliable {
		return s.memberlist.SendBestEffort(endpoint.MemberlistNode(), b)
	}

	return s.memberlist.SendReliable(endpoint.MemberlistNode(), b)
}

func (s *LocalPeer) Request(ctx context.Context, endpoint Endpoint, msg *pb.Peer_Envelope) (*pb.Peer_Envelope, error) {
	if endpoint == nil {
		return nil, status.Error(codes.NotFound, "endpoint not found")
	}

	if msg == nil {
		return nil, status.Error(codes.InvalidArgument, "message cannot be nil")
	}

	// Set up context with timeout
	const defaultTimeout = 30 * time.Second
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), defaultTimeout)
		defer cancel()
	} else {
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
			defer cancel()
		}
	}

	msg.Cid = "REQ"
	inbox := uuid.Must(uuid.NewV4())
	request := &pb.Frame{
		Id:        uuid.Must(uuid.NewV4()).String(),
		Inbox:     inbox.String(),
		Node:      s.endpoint.Name(),
		Timestamp: timestamppb.New(time.Now().UTC()),
		Payload:   &pb.Frame_Envelope{Envelope: msg},
	}

	b, err := proto.Marshal(request)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to marshal request: "+err.Error())
	}

	replyChan := make(chan *pb.Frame, 1)
	s.inbox.Register(request.Inbox, replyChan)
	defer func() {
		s.inbox.Deregister(request.Inbox)
		close(replyChan)
	}()

	// Send request with error handling
	if err := s.memberlist.SendReliable(endpoint.MemberlistNode(), b); err != nil {
		return nil, status.Error(codes.Unavailable,
			"failed to send request to "+endpoint.Name()+": "+err.Error())
	}

	// Wait for response with proper timeout handling
	select {
	case response, ok := <-replyChan:
		if !ok {
			return nil, status.Error(codes.Internal, "reply channel closed unexpectedly")
		}

		envelope := response.GetEnvelope()
		if envelope == nil {
			return nil, status.Error(codes.InvalidArgument, "received invalid response format")
		}

		// Handle error responses
		switch payload := envelope.Payload.(type) {
		case *pb.Peer_Envelope_Error:
			if payload.Error != nil {
				return nil, status.Error(codes.Code(payload.Error.Code), payload.Error.Message)
			}
		}

		return envelope, nil

	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, status.Error(codes.DeadlineExceeded,
				"request timeout after "+defaultTimeout.String())
		}
		return nil, status.Error(codes.Canceled, "request canceled")
	}
}

func (s *LocalPeer) BinaryLogBroadcast(b *pb.BinaryLog, toQueue bool) {
	select {
	case s.binaryLogBroadcastChan <- &binaryLogMsg{toQueue: toQueue, msg: b}:
		// Binary log queued successfully
	default:
		// playwind L12：累计丢弃数随日志输出，便于在日志平台上看趋势（不改 Metrics 接口）
		dropped := s.binaryLogDropped.Add(1)
		s.logger.Warn("Binary log broadcast channel full, dropping message",
			zap.String("node", b.Node),
			zap.Int64("version", b.Version),
			zap.Bool("to_queue", toQueue),
			zap.Int("channel_capacity", cap(s.binaryLogBroadcastChan)),
			zap.Int64("dropped_total", dropped))
	}
}

func (s *LocalPeer) Event(ctx context.Context, in *api.AnyRequest, names ...string) error {
	request := &pb.Frame{
		Id:        uuid.Must(uuid.NewV4()).String(),
		Node:      s.endpoint.Name(),
		Timestamp: timestamppb.New(time.Now().UTC()),
		Payload:   &pb.Frame_Event{Event: in},
	}

	b, err := proto.Marshal(request)
	if err != nil {
		return err
	}

	req := toPeerRequest(in)
	// 全局服务广播
	if len(names) < 1 {
		s.members.Range(func(key string, value Endpoint) bool {
			if err := s.memberlist.SendReliable(value.MemberlistNode(), b); err != nil {
				s.logger.Error("Failed to send broadcast", zap.String("name", key), zap.Error(err))
			}
			return true
		})

		s.GetServiceRegistry().Range(func(key string, value kit.Service) bool {
			if key == "nakama" {
				return true
			}

			for _, client := range value.GetClients() {
				if !client.AllowStream() {
					s.wk.Submit(func(evtCtx context.Context, logger *zap.Logger, c kit.Client, r *pb.Peer_Request) func() {
						return func() {
							if _, err := c.Do(ctx, r); err != nil {
								logger.Error("Failed to broadcast event within the cluster.", zap.Error(err), zap.String("role", c.Role()), zap.String("name", c.Name()))
							}
						}
					}(ctx, s.logger, client, req))
				} else {
					s.wk.Submit(func(logger *zap.Logger, c kit.Client, r *pb.Peer_Request) func() {
						return func() {
							if err := c.Send(r); err != nil {
								logger.Error("Failed to broadcast event within the cluster.", zap.Error(err), zap.String("role", c.Role()), zap.String("name", c.Name()))
							}
						}
					}(s.logger, client, req))
				}
			}
			return true
		})
		return nil
	}

	for _, name := range names {
		if name == "nakama" {
			s.members.Range(func(key string, value Endpoint) bool {
				if err := s.memberlist.SendReliable(value.MemberlistNode(), b); err != nil {
					s.logger.Error("Failed to send broadcast", zap.String("name", key), zap.Error(err))
				}
				return true
			})

			continue
		}

		clients, ok := s.GetServiceRegistry().Get(name)
		if !ok {
			continue
		}

		for _, client := range clients.GetClients() {
			if !client.AllowStream() {
				s.wk.Submit(func(evtCtx context.Context, logger *zap.Logger, c kit.Client, r *pb.Peer_Request) func() {
					return func() {
						if _, err := c.Do(ctx, r); err != nil {
							logger.Error("Failed to broadcast event within the cluster.", zap.Error(err), zap.String("role", c.Role()), zap.String("name", c.Name()))
						}
					}
				}(ctx, s.logger, client, req))
			} else {
				s.wk.Submit(func(logger *zap.Logger, c kit.Client, r *pb.Peer_Request) func() {
					return func() {
						if err := c.Send(r); err != nil {
							logger.Error("Failed to broadcast event within the cluster.", zap.Error(err), zap.String("role", c.Role()), zap.String("name", c.Name()))
						}
					}
				}(s.logger, client, req))
			}
		}
	}
	return nil
}

func (s *LocalPeer) InvokeMS(ctx context.Context, in *api.AnyRequest) (*api.AnyResponseWriter, error) {
	if in.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "Invalid Argument")
	}

	request := toPeerRequest(in)
	maps.Copy(request.Context, s.runtimeConfig.Environment)
	maps.Copy(request.Context, in.GetContext())
	endpoint, ok := s.GetServiceRegistry().Get(in.Name)
	if !ok {
		return nil, status.Error(codes.Unavailable, "Service Unavailable")
	}

	resp, err := endpoint.Do(ctx, request)
	if err != nil {
		return nil, err
	}

	if resp == nil {
		return &api.AnyResponseWriter{}, nil
	}

	w, ns := toAnyResponseWriter(resp)
	if ns != nil {
		_ = sendAnyResponseWriter(context.Background(), s.logger, s.db, s.tracker, s.messageRouter, "", nil, ns, resp.GetRecipient())
	}
	return w, nil
}

func (s *LocalPeer) SendMS(ctx context.Context, in *api.AnyRequest) error {
	if in.Name == "" {
		return status.Error(codes.InvalidArgument, "Invalid Argument")
	}

	request := toPeerRequest(in)
	maps.Copy(request.Context, s.runtimeConfig.Environment)
	maps.Copy(request.Context, in.GetContext())
	endpoint, ok := s.GetServiceRegistry().Get(in.Name)
	if !ok {
		return status.Error(codes.Unavailable, "Service Unavailable")
	}
	return endpoint.Send(request)
}

func (s *LocalPeer) processIncoming() {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("Recovered from panic in processIncoming", zap.Any("error", r), zap.String("debug", string(debug.Stack())))
		}
	}()

	for {
		select {
		case <-s.ctx.Done():
			return

		case msg, ok := <-s.msgChan:
			if !ok {
				return
			}
			s.handleIncoming(msg)
		}
	}
}

// handleIncoming 处理一条集群消息。playwind L8：逐条 recover ——
// 原来 recover 只包在 processIncoming 整个 goroutine 外层，任何一条消息的处理 panic 都会让这个 goroutine 退出，
// 该节点从此不再处理聊天直推、binary log、全量同步，且没有任何崩溃迹象。
func (s *LocalPeer) handleIncoming(msg *peerMsg) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("Recovered from panic handling peer message", zap.Int("msg_type", msg.msgType), zap.Any("error", r), zap.String("debug", string(debug.Stack())))
		}
	}()

	switch msg.msgType {
	case PeerMsg_NOTIFY:
		s.onNotifyMsg(msg.data)

	case PeerMsg_REMOTESTATE:
		s.onMergeRemoteState(msg.data, false)

	case PeerMsg_REMOTESTATEJOIN:
		s.onMergeRemoteState(msg.data, true)

	default:
	}
}

func (s *LocalPeer) GetCacher() *PeerCacher {
	return s.cacher
}

// processWatch：playwind L14 ⑥。用原生 clientv3 watch 服务前缀，断开后自动重建。
// 先 Get 拿到条目与 revision，再从 revision+1 开 watch，两者之间不漏事件；
// 原 kit Watch 在通道结束 / Canceled 时直接 return 且不通知，之后注册表永远不再更新。
func (s *LocalPeer) processWatch() {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("Recovered from panic in processWatch", zap.Any("error", r), zap.String("debug", string(debug.Stack())))
		}
		s.logger.Info("Stopped service watch for cluster")
	}()

	s.logger.Info("Starting service watch for cluster")
	cli := s.etcdClient.GetClient()
	prefix := s.etcdClient.ServicePrefix()
	backoff := time.Second
	sleep := func() bool {
		select {
		case <-s.ctx.Done():
			return false
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > 10*time.Second {
			backoff = 10 * time.Second
		}
		return true
	}

	for s.ctx.Err() == nil {
		rev, err := s.syncServices()
		if err != nil {
			s.logger.Warn("Failed to sync cluster services from etcd, will retry", zap.Error(err))
			if !sleep() {
				return
			}
			continue
		}
		// etcd 可达：正在退避的重新注册立即重试
		if s.registrar != nil {
			s.registrar.Kick()
		}

		wctx, cancel := context.WithCancel(clientv3.WithRequireLeader(s.ctx))
		wch := cli.Watch(wctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1))
		backoff = time.Second
		reason := s.consumeWatch(wch)
		cancel()
		if s.ctx.Err() != nil {
			return
		}
		s.logger.Warn("Service watch for cluster broken, rebuilding", zap.String("reason", reason))
		if !sleep() {
			return
		}
	}
}

// consumeWatch 处理 watch 事件直到通道结束、被取消或出错，返回原因。
func (s *LocalPeer) consumeWatch(wch clientv3.WatchChan) string {
	for {
		select {
		case <-s.ctx.Done():
			return "shutdown"
		case wr, ok := <-wch:
			if !ok {
				return "channel_closed"
			}
			if wr.Canceled {
				return "canceled"
			}
			if err := wr.Err(); err != nil {
				return err.Error()
			}
			if len(wr.Events) > 0 {
				s.onServiceUpdate()
			}
		}
	}
}

func (s *LocalPeer) processBinaryLogBroadcast() {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("Recovered from panic in processBinaryLogBroadcast", zap.Any("error", r), zap.String("debug", string(debug.Stack())))
		}
	}()

	for {
		select {
		case <-s.ctx.Done():
			return

		case m, ok := <-s.binaryLogBroadcastChan:
			if !ok {
				return
			}

			m.msg.Node = s.endpoint.Name()
			m.msg.Version = s.binaryLog.RefreshVersion()
			frame := &pb.Frame{
				Id:        uuid.Must(uuid.NewV4()).String(),
				Inbox:     "",
				Node:      m.msg.Node,
				Timestamp: timestamppb.New(time.Now().UTC()),
				Payload:   &pb.Frame_BinaryLog{BinaryLog: m.msg},
			}
			bytes, _ := proto.Marshal(frame)
			// 如果不加入队列
			// 那么就直接实时发出去
			// playwind L15 注意：toQueue=true（gossip）与直发共用同一个版本号序列；gossip 晚到的日志
			// 版本必然低于之后直发的日志，接收端会把它当旧日志跳过。需要可靠送达的日志不要用 toQueue=true。
			if !m.toQueue {
				// playwind L15：按目标节点入队，由各节点自己的 goroutine 按顺序发；一个节点慢不再拖住所有日志
				s.members.Range(func(key string, value Endpoint) bool {
					if value.Name() == s.endpoint.Name() {
						return true
					}
					s.senders.enqueue(value.Name(), bytes)
					return true
				})
			} else {
				s.transmitLimitedQueue.QueueBroadcast(&PeerBroadcast{
					name:     frame.Id,
					msg:      bytes,
					finished: nil,
				})
			}
		}
	}
}

func (s *LocalPeer) onServiceUpdate() {
	if s.etcdClient == nil {
		return
	}
	if _, err := s.syncServices(); err != nil {
		s.logger.Warn("failed to GetEntries", zap.Error(err))
	}
}

// syncServices 从 etcd 取当前全部条目并应用到注册表，返回这次读取的 revision。
func (s *LocalPeer) syncServices() (int64, error) {
	ctx, cancel := context.WithTimeout(s.ctx, registrationOpTimeout)
	resp, err := s.etcdClient.GetClient().Get(ctx, s.etcdClient.ServicePrefix(), clientv3.WithPrefix())
	cancel()
	if err != nil {
		return 0, err
	}
	entries := make([]string, len(resp.Kvs))
	for i, kv := range resp.Kvs {
		entries[i] = string(kv.Value)
	}
	s.applyServiceEntries(entries, time.Now())
	return resp.Header.Revision, nil
}

// removalGrace：playwind L14 R2 的宽限期。
func (s *LocalPeer) removalGrace() time.Duration {
	if s.config != nil && s.config.RegistryRemovalGraceSec > 0 {
		return time.Duration(s.config.RegistryRemovalGraceSec) * time.Second
	}
	return defaultRegistryRemovalGrace
}

// applyServiceEntries 按 etcd 条目更新注册表。新出现的节点立即加入；
// playwind L14 R2：从条目中消失的节点**延迟移除**——持续消失超过宽限期，或 memberlist 已报告它离开，才移除。
// etcd 整体中断再恢复的几秒里，各节点读到的条目残缺且彼此不同；立即删除会让各节点的哈希环不一致，
// 同一个排行榜回调被两个节点各执行一次（重复发奖）。本节点自己从不移除（由 R1 管）。
func (s *LocalPeer) applyServiceEntries(entries []string, now time.Time) {
	s.svcMu.Lock()
	defer s.svcMu.Unlock()

	nodes := make(map[string]map[string]bool)
	nodesname := make([]string, 0, len(entries))
	for _, v := range entries {
		var md pb.NodeMeta
		if err := s.protojsonUnmarshaler.Unmarshal([]byte(v), &md); err != nil {
			s.logger.Warn("failed to Unmarshal node meta", zap.Error(err), zap.String("md", v))
			continue
		}

		nodesname = append(nodesname, md.Name)
		if m, ok := nodes[md.Role]; ok {
			m[md.Name] = true
		} else {
			nodes[md.Role] = make(map[string]bool)
			nodes[md.Role][md.Name] = true
		}

		client, err := s.serviceRegistry.Register(&md, s.handlerByPeerResponseWriter)
		if err != nil {
			s.logger.Error("failed to register service", zap.Error(err), zap.String("md", v))
			continue
		}

		if md.Role == kit.SERVICE_NAME {
			// skip main service
			continue
		}

		if dialConnected, _ := client.Connected(); dialConnected {
			continue
		}

		m := make(metadata.MD)
		m.Append("node", s.endpoint.Name())
		m.Append("role", kit.SERVICE_NAME)

		opt := kit.NewClientOptions()
		if s.config.Grpc != nil {
			opt = kit.ToClientOptions(s.config.Grpc)
		}

		opt.AllowStream = true
		if err := client.Dial(m, opt); err != nil {
			s.logger.Error("failed connect to service", zap.Error(err), zap.String("md", v))
		}
	}

	grace := s.removalGrace()
	nodesremoved := make([]string, 0)
	nodespending := make([]string, 0)
	seen := make(map[string]bool)
	s.serviceRegistry.Range(func(key string, value kit.Service) bool {
		m := nodes[key]
		removed := make([]string, 0)
		for _, client := range value.GetClients() {
			name := client.Name()
			pendingKey := key + "/" + name
			seen[pendingKey] = true
			if m[name] {
				delete(s.pendingRemoval, pendingKey)
				continue
			}
			if key == kit.SERVICE_NAME && name == s.endpoint.Name() {
				continue // 本节点自己：缺席说明本节点注册不健康，由 R1 停止执行，环里保留自己以免与他人视图不一致
			}
			first, pending := s.pendingRemoval[pendingKey]
			if !pending {
				first = now
				s.pendingRemoval[pendingKey] = now
			}
			_, inMemberlist := s.members.Load(name)
			leftMemberlist := key == kit.SERVICE_NAME && !inMemberlist
			if leftMemberlist || now.Sub(first) >= grace {
				removed = append(removed, name)
				delete(s.pendingRemoval, pendingKey)
				continue
			}
			nodespending = append(nodespending, name)
		}
		if len(removed) > 0 {
			nodesremoved = append(nodesremoved, removed...)
			s.serviceRegistry.Deregister(key, removed...)
		}
		return true
	})
	for k := range s.pendingRemoval {
		if !seen[k] {
			delete(s.pendingRemoval, k)
		}
	}
	// 定期对账每 5 秒调一次：集合没变化时只记 Debug，避免刷屏
	sort.Strings(nodesname)
	sig := strings.Join(nodesname, ",")
	if sig != s.lastServicesSig || len(nodesremoved) > 0 || len(nodespending) > 0 {
		s.lastServicesSig = sig
		s.logger.Info("Updated services for cluster", zap.Strings("nodes", nodesname), zap.Strings("removed", nodesremoved), zap.Strings("pending_removal", nodespending))
	} else {
		s.logger.Debug("Updated services for cluster", zap.Strings("nodes", nodesname))
	}
}

func (s *LocalPeer) onNotifyMsg(msg []byte) {
	var frame pb.Frame
	if err := proto.Unmarshal(msg, &frame); err != nil {
		s.logger.Error("Failed to unmarshal NotifyMsg", zap.Error(err))
		return
	}

	switch v := frame.Payload.(type) {
	case *pb.Frame_BinaryLog:
		s.handleBinaryLog(frame.GetBinaryLog())

	case *pb.Frame_Status:
	case *pb.Frame_Envelope:
		if v.Envelope == nil {
			return
		}

		cid := v.Envelope.GetCid()
		switch cid {
		case "REQ", "":
			s.onRequest(&frame)

		case "RESP":
			s.onResponseWriter(&frame)

		default:
			s.logger.Error("", zap.String("No corresponding CID found.", cid))
		}

	case *pb.Frame_Event:
		if fn := s.runtime.EventPeer(); fn != nil {
			evtCtx := NewRuntimeGoContext(s.ctx, s.Local().Name(), "", s.runtimeConfig.Environment, RuntimeExecutionModePeerEvent, nil, nil, "", 0, "", "", nil, "", "", "", "")
			fn(evtCtx, NewRuntimeGoLogger(s.logger), v.Event)
		}
	}
}

func (s *LocalPeer) onMergeRemoteState(buf []byte, join bool) {
	var state pb.State
	if err := proto.Unmarshal(buf, &state); err != nil {
		s.logger.Error("Failed to unmarshal MergeRemoteState", zap.Error(err))
		return
	}

	trackerNodes, otherNodes := selectMergeTargets(&state, s.endpoint.Name(), s.binaryLog.GetVersionByNode)

	// 在线记录：按节点一次加锁整体替换（L11）
	for node, stateNode := range trackerNodes {
		start := time.Now()
		s.tracker.ReplaceNodeState(node, stateNode.GetPresences())
		s.logger.Debug("Replaced node presences from remote state.", zap.String("node", node), zap.Int("presences", len(stateNode.GetPresences())), zap.Int64("duration_us", time.Since(start).Microseconds()), zap.Bool("version_equal", otherNodes[node] == nil))
	}

	// 匹配 / 组队索引与版本号：维持原判断（严格更新的版本才处理）
	nodeNames := make(map[string]bool, len(otherNodes))
	for node := range otherNodes {
		nodeNames[node] = true
	}
	s.matchmaker.RemoveAll(nodeNames)
	for node, stateNode := range otherNodes {
		s.binaryLog.SetVersionByNode(node, stateNode.Version)

		matchmakerExtracts := make([]*MatchmakerExtract, len(stateNode.GetMatchmaker()))
		for k, v := range stateNode.GetMatchmaker() {
			matchmakerExtracts[k] = pb2MatchmakerExtract(v)
		}
		s.matchmaker.Insert(matchmakerExtracts)
		s.partyRegistry.SyncData(s.ctx, node, stateNode.GetPartyIndexEntry())
		s.logger.Debug("processed MergeRemoteState", zap.String("node", node), zap.Any("state", stateNode))
	}
}

func (s *LocalPeer) onResponseWriter(frame *pb.Frame) {
	if len(frame.Inbox) == 0 {
		s.logger.Warn("Received response frame with empty inbox")
		return
	}
	s.inbox.Send(frame)
}

func (s *LocalPeer) onBan(node string, presence *pb.BanValue) {}

// playwind L15：远端节点的状态 / meta 更新
func (s *LocalPeer) onUpdateTrack(node string, presence *pb.Presence) {
	if node == s.endpoint.Name() {
		return
	}
	sessionID := uuid.FromStringOrNil(presence.SessionID)
	userID := uuid.FromStringOrNil(presence.UserID)
	if sessionID.IsNil() || userID.IsNil() || len(presence.Stream) != len(presence.Meta) {
		s.logger.Warn("onUpdateTrack invalid presence", zap.String("SessionID", presence.SessionID), zap.String("userID", presence.UserID), zap.String("node", node))
		return
	}
	for k, v := range presence.Stream {
		s.tracker.Update(s.ctx, sessionID, pb2PresenceStream(v), userID, pb2PresenceMeta(presence.Meta[k]), node)
	}
}

func (s *LocalPeer) onTrack(node string, presence *pb.Presence) {
	if node == s.endpoint.Name() {
		return
	}

	ops := make([]*TrackerOp, len(presence.Stream))
	for k, v := range presence.Stream {
		ops[k] = &TrackerOp{
			Stream: pb2PresenceStream(v),
			Meta:   pb2PresenceMeta(presence.Meta[k]),
		}
	}

	sessionID := uuid.FromStringOrNil(presence.SessionID)
	userID := uuid.FromStringOrNil(presence.UserID)
	if sessionID.IsNil() || userID.IsNil() {
		s.logger.Warn("onTrack sessionID/userID is nil", zap.String("SessionID", presence.SessionID), zap.String("userID", presence.UserID), zap.String("node", node))
		return
	}

	ok := s.tracker.TrackMulti(s.ctx, sessionID, ops, userID, node)
	if !ok {
		s.logger.Warn("TrackMulti failed", zap.String("SessionID", presence.SessionID), zap.String("userID", presence.UserID), zap.String("node", node))
		return
	}
}

func (s *LocalPeer) onUntrack(node string, presence *pb.UntrackValue) {
	if node == s.endpoint.Name() {
		return
	}

	sessionID := uuid.FromStringOrNil(presence.GetSessionID())
	userID := uuid.FromStringOrNil(presence.GetUserID())
	modeSize := len(presence.Modes)
	streamSize := len(presence.GetStream())
	if modeSize > 0 {
		modes := make(map[uint8]struct{}, modeSize)
		for _, mode := range presence.GetModes() {
			modes[uint8(mode)] = struct{}{}
		}

		var skip PresenceStream
		if presence.Skip != nil {
			skip = pb2PresenceStream(presence.GetSkip())
		}

		s.tracker.UntrackLocalByModes(sessionID, modes, skip)
		return
	}

	if sessionID.IsNil() && userID.IsNil() && streamSize > 0 {
		for _, stream := range presence.GetStream() {
			s.tracker.UntrackLocalByStream(pb2PresenceStream(stream))
		}
		return
	}

	if !sessionID.IsNil() && streamSize == 0 {
		s.tracker.UntrackAll(sessionID, runtime.PresenceReason(presence.GetReason()), node)
		return
	}

	for _, stream := range presence.GetStream() {
		s.tracker.Untrack(sessionID, pb2PresenceStream(stream), userID, node)
	}
}
