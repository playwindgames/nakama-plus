// Copyright 2026 Playwind. Patch layer L15 (direct binary log send).
//
// playwind L15：直发的 binary log 按目标节点各用一个有界队列 + 一个发送 goroutine。
//   - 原来在唯一的 processBinaryLogBroadcast goroutine 里对每个节点串行 SendReliable：任何一个节点卡住
//     （TCP 超时默认 10s）都会让所有日志排队，L12 的输入通道满了就丢。
//   - 每个节点一个 goroutine、FIFO 发送 ⇒ 同一目标节点按版本顺序发出；一个节点慢不影响别的节点。
//   - 队列满丢弃这一条并按节点计数；发送失败不重试（重试会打乱顺序），丢失由 L11 全量同步补。
package server

import (
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

const peerSenderWarnInterval = time.Minute

type peerSender struct {
	name  string
	ch    chan []byte
	stop  chan struct{}
	once  sync.Once
	sent  atomic.Int64
	fail  atomic.Int64
	drop  atomic.Int64
	warnA atomic.Int64 // 上次发送失败 Warn 的 unix 秒
	warnB atomic.Int64 // 上次队列满 Warn 的 unix 秒
}

func (ps *peerSender) close() {
	ps.once.Do(func() { close(ps.stop) })
}

// peerSenders 管理所有目标节点的发送器。
type peerSenders struct {
	logger    *zap.Logger
	queueSize int
	// send 实际发送：生产中是「按名字查当前 endpoint + memberlist.SendReliable」；返回 ok=false 表示该节点已不在成员中。
	send func(name string, msg []byte) (ok bool, err error)

	mu      sync.Mutex
	senders map[string]*peerSender
	closed  bool
}

func newPeerSenders(logger *zap.Logger, queueSize int, send func(name string, msg []byte) (bool, error)) *peerSenders {
	return &peerSenders{
		logger:    logger,
		queueSize: queueSize,
		send:      send,
		senders:   make(map[string]*peerSender),
	}
}

// enqueue 把一条消息放进目标节点的队列；不阻塞。
func (p *peerSenders) enqueue(name string, msg []byte) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	ps, ok := p.senders[name]
	if !ok {
		ps = &peerSender{name: name, ch: make(chan []byte, p.queueSize), stop: make(chan struct{})}
		p.senders[name] = ps
		go p.run(ps)
	}
	p.mu.Unlock()

	select {
	case ps.ch <- msg:
	default:
		dropped := ps.drop.Add(1)
		if p.shouldWarn(&ps.warnB) {
			p.logger.Warn("Peer send queue full, dropping binary log",
				zap.String("node", name),
				zap.Int("queue_size", cap(ps.ch)),
				zap.Int64("dropped_total", dropped))
		}
	}
}

func (p *peerSenders) run(ps *peerSender) {
	defer p.remove(ps)
	for {
		select {
		case <-ps.stop:
			return
		case msg := <-ps.ch:
			// 先看是否已停止：stop 与 ch 同时就绪时 select 随机选，停止后不应再发
			select {
			case <-ps.stop:
				return
			default:
			}
			ok, err := p.send(ps.name, msg)
			if !ok {
				// 节点已不在成员中（离开与入队竞争时会出现）：退出，后续消息不会再给它入队
				return
			}
			if err != nil {
				failed := ps.fail.Add(1)
				if p.shouldWarn(&ps.warnA) {
					p.logger.Warn("Failed to send binary log to peer",
						zap.String("node", ps.name),
						zap.Int64("failed_total", failed),
						zap.Int64("sent_total", ps.sent.Load()),
						zap.Error(err))
				}
				continue
			}
			ps.sent.Add(1)
		}
	}
}

// remove 只删除仍是这个实例的条目：同名节点重新加入后建的新发送器不能被旧的误删。
func (p *peerSenders) remove(ps *peerSender) {
	ps.close()
	p.mu.Lock()
	if cur, ok := p.senders[ps.name]; ok && cur == ps {
		delete(p.senders, ps.name)
	}
	p.mu.Unlock()
}

// closeNode 在节点离开时调用：关闭它的发送器，队列里剩余的消息丢弃。
func (p *peerSenders) closeNode(name string) {
	p.mu.Lock()
	ps, ok := p.senders[name]
	if ok {
		delete(p.senders, name)
	}
	p.mu.Unlock()
	if ok {
		ps.close()
	}
}

// closeAll 在关停时调用；之后 enqueue 为空操作。不等待在途的发送（它自己有 TCP 超时）。
func (p *peerSenders) closeAll() {
	p.mu.Lock()
	p.closed = true
	all := p.senders
	p.senders = make(map[string]*peerSender)
	p.mu.Unlock()
	for _, ps := range all {
		ps.close()
	}
}

func (p *peerSenders) shouldWarn(last *atomic.Int64) bool {
	now := time.Now().Unix()
	prev := last.Load()
	if now-prev < int64(peerSenderWarnInterval/time.Second) {
		return false
	}
	return last.CompareAndSwap(prev, now)
}
