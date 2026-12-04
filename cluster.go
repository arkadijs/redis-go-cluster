// Copyright 2015 Joel Wu
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redis

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Options is used to initialize a new redis cluster.
type Options struct {
	StartNodes []string // Startup nodes; also the fallback to rediscover the cluster when every known node is gone

	ConnTimeout  time.Duration // Connection timeout
	ReadTimeout  time.Duration // Read timeout (idle timeout between reads of a reply)
	WriteTimeout time.Duration // Write timeout

	KeepAlive int           // Maximum keep alive connecion in each node
	AliveTime time.Duration // Keep alive timeout

	// TLSConfig enables TLS (ElastiCache/MemoryDB "in-transit encryption"). The server name is taken from the
	// node address unless TLSConfig.ServerName is set; set it when CLUSTER SLOTS announces IPs but the
	// certificate carries the cluster's DNS name.
	TLSConfig *tls.Config
	// Username and Password are sent with AUTH when a connection is opened (Password alone for the default user).
	Username string
	Password string
}

const (
	kClusterSlots = 16384

	// maxRedirects bounds MOVED/ASK chasing for a single command.
	maxRedirects = 5
	// minUpdateInterval spaces topology refreshes triggered by errors, so a failing node or a MOVED storm
	// cannot turn into a storm of CLUSTER SLOTS.
	minUpdateInterval = time.Second
)

// Cluster is a redis client that manage connections to redis nodes,
// cache and update cluster info, and execute all kinds of commands.
// Multiple goroutines may invoke methods on a cluster simutaneously.
type Cluster struct {
	slots [kClusterSlots]*redisNode
	nodes map[string]*redisNode
	seeds []string

	connTimeout  time.Duration
	readTimeout  time.Duration
	writeTimeout time.Duration

	keepAlive int
	aliveTime time.Duration

	tlsConfig *tls.Config
	username  string
	password  string

	updateTime time.Time // last successful topology update
	// refreshAttempt is the start of the last refresh attempt, successful or not; error-triggered refreshes are
	// spaced from it so that a dead node cannot turn every failing command into a refresh
	refreshAttempt time.Time
	updateList     chan updateMesg

	rwLock sync.RWMutex

	// refreshMu serialises topology refreshes
	refreshMu sync.Mutex

	closed bool
	done   chan struct{}
}

type updateMesg struct {
	node      *redisNode
	movedTime time.Time
}

// NewCluster create a new redis cluster client with specified options.
func NewCluster(options *Options) (*Cluster, error) {
	cluster := &Cluster{
		nodes:        make(map[string]*redisNode),
		seeds:        append([]string(nil), options.StartNodes...),
		connTimeout:  options.ConnTimeout,
		readTimeout:  options.ReadTimeout,
		writeTimeout: options.WriteTimeout,
		keepAlive:    options.KeepAlive,
		aliveTime:    options.AliveTime,
		tlsConfig:    options.TLSConfig,
		username:     options.Username,
		password:     options.Password,
		updateList:   make(chan updateMesg, 1),
		done:         make(chan struct{}),
	}

	if err := cluster.refresh(nil); err != nil {
		return nil, fmt.Errorf("NewCluster: no valid node in %v: %v", options.StartNodes, err)
	}

	go cluster.handleUpdate()

	return cluster, nil
}

func (cluster *Cluster) newNode(addr string) *redisNode {
	return &redisNode{
		address:      addr,
		connTimeout:  cluster.connTimeout,
		readTimeout:  cluster.readTimeout,
		writeTimeout: cluster.writeTimeout,
		keepAlive:    cluster.keepAlive,
		aliveTime:    cluster.aliveTime,
		tlsConfig:    cluster.tlsConfig,
		username:     cluster.username,
		password:     cluster.password,
	}
}

// Do excute a redis command with random number arguments. First argument will
// be used as key to hash to a slot, so it only supports a subset of redis
// commands.
//
// SUPPORTED: most commands of keys, strings, lists, sets, sorted sets, hashes.
// NOT SUPPORTED: scripts, transactions, clusters.
//
// Particularly, MSET/MSETNX/MGET are supported using result aggregation.
// To MSET/MSETNX, there's no atomicity gurantee that given keys are set at once.
// It's possible that some keys are set, while others not.
//
// A command that failed after it may have been sent (read timeout, connection reset) is NOT retried, as that
// could execute it twice. MOVED and ASK redirects are followed (up to a limit), and a command whose node
// cannot be connected to is retried on another node.
//
// See README.md for more details.
// See full redis command list: http://www.redis.io/commands
func (cluster *Cluster) Do(cmd string, args ...interface{}) (interface{}, error) {
	if len(args) < 1 {
		return nil, fmt.Errorf("Do: no key found in args")
	}

	switch strings.ToUpper(cmd) {
	case "MSET", "MSETNX":
		return cluster.multiSet(cmd, args...)
	case "MGET":
		return cluster.multiGet(cmd, args...)
	}

	return cluster.doKeyed(cmd, args...)
}

// doKeyed runs a command whose first argument is the key of a single slot.
func (cluster *Cluster) doKeyed(cmd string, args ...interface{}) (interface{}, error) {
	node, err := cluster.getNodeByKey(args[0])
	if err != nil {
		return nil, fmt.Errorf("Do: %v", err)
	}

	reply, err := node.do(cmd, args...)

	return cluster.followUp(node, reply, err, cmd, args)
}

// followUp interprets the first reply of a command: it follows redirects, retries on another node when the
// node was unreachable, and asks for a topology refresh when the reply says the topology changed.
func (cluster *Cluster) followUp(
	node *redisNode, reply interface{}, err error, cmd string, args []interface{},
) (interface{}, error) {
	for redirects := 0; ; redirects++ {
		if err != nil {
			// the command may or may not have been executed: report it, but the node is suspect
			cluster.inform(node)

			return nil, fmt.Errorf("Do: %v", err)
		}

		switch checkReply(reply) {
		case kRespOK:
			return reply, nil
		case kRespError:
			if isStaleTopologyError(reply) {
				cluster.inform(node)
			}

			return reply, nil
		case kRespConnTimeout:
			if redirects >= maxRedirects {
				return nil, fmt.Errorf("Do: too many redirects")
			}

			node, reply, err = cluster.retryElsewhere(node, cmd, args)
			if node == nil {
				return reply, err
			}
		case kRespMove, kRespAsk:
			if redirects >= maxRedirects {
				return nil, fmt.Errorf("Do: too many redirects, last: %v", reply)
			}

			msg := reply.(redisError).Error()
			isMove := checkReply(reply) == kRespMove

			target, terr := redirectTarget(msg)
			if terr != nil {
				return nil, fmt.Errorf("Do: %v", terr)
			}

			if isMove {
				// cluster has changed, inform update routine
				cluster.inform(node)
			}

			newNode, nerr := cluster.nodeForRedirect(target)
			if nerr != nil {
				return nil, fmt.Errorf("Do: %v", nerr)
			}

			if isMove {
				reply, err = newNode.do(cmd, args...)
			} else {
				reply, err = cluster.askDo(newNode, cmd, args)
			}

			node = newNode
		default:
			return reply, nil
		}
	}
}

// redirectTarget extracts the address from "MOVED <slot> <addr>" / "ASK <slot> <addr>".
func redirectTarget(msg string) (string, error) {
	fields := strings.Split(msg, " ")
	if len(fields) != 3 {
		return "", fmt.Errorf("invalid redirect \"%s\"", msg)
	}

	return fields[2], nil
}

// nodeForRedirect finds the node a redirect points to. A node that is new to us (failover, scale-out) is
// learned by refreshing the topology once.
func (cluster *Cluster) nodeForRedirect(addr string) (*redisNode, error) {
	node, err := cluster.getNodeByAddr(addr)
	if err == nil {
		return node, nil
	}

	if refreshErr := cluster.refreshIfStale(minUpdateInterval / 4); refreshErr != nil {
		return nil, fmt.Errorf("redirect to unknown node %s, topology refresh failed: %v", addr, refreshErr)
	}

	return cluster.getNodeByAddr(addr)
}

// Close cluster connection, any subsequent method call will fail. It is safe to call it more than once.
func (cluster *Cluster) Close() {
	cluster.rwLock.Lock()
	defer cluster.rwLock.Unlock()

	if cluster.closed {
		return
	}

	cluster.closed = true
	close(cluster.done)

	for addr, node := range cluster.nodes {
		node.shutdown()
		delete(cluster.nodes, addr)
	}
}

// askDo sends the command to the node the slot is being migrated to, preceded by ASKING.
func (cluster *Cluster) askDo(node *redisNode, cmd string, args []interface{}) (interface{}, error) {
	conn, err := node.getConn()
	if err != nil {
		return nil, fmt.Errorf("askDo: %v", err)
	}

	if err = conn.send("ASKING"); err == nil {
		err = conn.send(cmd, args...)
	}

	if err == nil {
		err = conn.flush()
	}

	if err != nil {
		conn.shutdown()

		return nil, fmt.Errorf("askDo: %v", err)
	}

	re, err := String(conn.receive())
	if err != nil || re != "OK" {
		conn.shutdown()

		return nil, fmt.Errorf("askDo: ASKING failed: %v %v", re, err)
	}

	reply, err := conn.receive()
	if err != nil {
		conn.shutdown()

		return nil, fmt.Errorf("askDo: %v", err)
	}

	node.releaseConn(conn)

	return reply, nil
}

// otherNode returns a node other than the given one, or nil if there is none.
func (cluster *Cluster) otherNode(node *redisNode) *redisNode {
	cluster.rwLock.RLock()
	defer cluster.rwLock.RUnlock()

	for _, other := range cluster.nodes {
		if other.address != node.address {
			return other
		}
	}

	return nil
}

// retryElsewhere handles a node we could not connect to (the command was never sent, so it is safe to try
// again): the topology is probably stale, so ask for a refresh and try the command on another node, which
// either owns the slot now or redirects us to the node that does.
func (cluster *Cluster) retryElsewhere(
	node *redisNode, cmd string, args []interface{},
) (*redisNode, interface{}, error) {
	cluster.inform(node)

	other := cluster.otherNode(node)
	if other == nil {
		return nil, nil, fmt.Errorf("Do: cannot connect to %s", node.address)
	}

	reply, err := other.do(cmd, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("Do: %v", err)
	}

	if _, ok := reply.(redisError); !ok {
		// we happen to choose the right node, which means that cluster has changed
		return other, reply, nil
	}

	errMsg := reply.(redisError).Error()

	if checkReply(reply) == kRespMove {
		// When MOVED points back to the unreachable node it is just a connection problem. Otherwise a new
		// master has taken over the slot: follow the redirect.
		if target, terr := redirectTarget(errMsg); terr == nil && target == node.address {
			return nil, nil, fmt.Errorf("Do: cannot connect to %s", node.address)
		}

		return other, reply, nil
	}

	if checkReply(reply) == kRespAsk {
		return other, reply, nil
	}

	return nil, nil, errors.New(errMsg)
}

const (
	kRespOK          = 0
	kRespMove        = 1
	kRespAsk         = 2
	kRespConnTimeout = 3
	kRespError       = 4
)

func checkReply(reply interface{}) int {
	if _, ok := reply.(redisError); !ok {
		return kRespOK
	}

	errMsg := reply.(redisError).Error()

	if len(errMsg) >= 3 && string(errMsg[:3]) == "ASK" {
		return kRespAsk
	}

	if len(errMsg) >= 5 && string(errMsg[:5]) == "MOVED" {
		return kRespMove
	}

	if len(errMsg) >= 12 && string(errMsg[:12]) == "ECONNTIMEOUT" {
		return kRespConnTimeout
	}

	return kRespError
}

// isStaleTopologyError reports error replies that mean the node we talked to is no longer the master of the
// slot (a demoted master answers writes with READONLY).
func isStaleTopologyError(reply interface{}) bool {
	e, ok := reply.(redisError)

	return ok && strings.HasPrefix(string(e), "READONLY")
}

// slotRange is an inclusive range of hash slots.
type slotRange struct{ start, end uint16 }

// parseSlots parses a CLUSTER SLOTS reply into the master address and the slot ranges it serves. The reply
// shape differs between versions and settings: Redis 7 / Valkey add a metadata element to every node entry,
// and the endpoint of a node can be an IP, a hostname, "?" or NULL (cluster-preferred-endpoint-type); in the
// last two cases the address we asked is the one to use. Replica entries are ignored.
func parseSlots(info []interface{}, queried string) (map[string][]slotRange, error) {
	queriedHost, _, _ := net.SplitHostPort(queried)

	var covered [kClusterSlots]bool

	nslots := 0
	slots := make(map[string][]slotRange)

	for _, i := range info {
		m, err := Values(i, nil)
		if err != nil || len(m) < 3 {
			return nil, errors.New("invalid CLUSTER SLOTS entry")
		}

		start, err := Int(m[0], nil)
		if err != nil {
			return nil, errors.New("invalid CLUSTER SLOTS slot range")
		}

		end, err := Int(m[1], nil)
		if err != nil {
			return nil, errors.New("invalid CLUSTER SLOTS slot range")
		}

		if start < 0 || end < start || end >= kClusterSlots {
			return nil, fmt.Errorf("CLUSTER SLOTS range %d-%d is invalid", start, end)
		}

		node, err := Values(m[2], nil)
		if err != nil || len(node) < 2 {
			return nil, errors.New("invalid CLUSTER SLOTS node entry")
		}

		var host string

		switch h := node[0].(type) {
		case []byte:
			host = string(h)
		case string:
			host = h
		case nil:
		default:
			return nil, errors.New("invalid CLUSTER SLOTS node endpoint")
		}

		if host == "" || host == "?" {
			host = queriedHost
		}

		port, err := Int(node[1], nil)
		if err != nil || port <= 0 || port > 65535 {
			return nil, errors.New("invalid CLUSTER SLOTS node port")
		}

		for s := start; s <= end; s++ {
			if covered[s] {
				return nil, fmt.Errorf("CLUSTER SLOTS assigns slot %d twice", s)
			}

			covered[s] = true
		}

		nslots += end - start + 1
		addr := net.JoinHostPort(host, strconv.Itoa(port))
		slots[addr] = append(slots[addr], slotRange{uint16(start), uint16(end)})
	}

	// TODO: Is full coverage really needed?
	if nslots != kClusterSlots {
		return nil, fmt.Errorf("slots not full covered (%d of %d)", nslots, kClusterSlots)
	}

	return slots, nil
}

func (cluster *Cluster) update(node *redisNode) error {
	reply, err := node.do("CLUSTER", "SLOTS")
	if err != nil {
		return fmt.Errorf("update: %s: %v", node.address, err)
	}

	if e, ok := reply.(redisError); ok {
		if checkReply(reply) == kRespConnTimeout {
			return fmt.Errorf("update: cannot connect to %s", node.address)
		}

		return fmt.Errorf("update: %s: %s (is cluster mode enabled?)", node.address, string(e))
	}

	info, err := Values(reply, nil)
	if err != nil {
		return fmt.Errorf("update: %s: %v", node.address, err)
	}

	slots, err := parseSlots(info, node.address)
	if err != nil {
		return fmt.Errorf("update: %s: %v", node.address, err)
	}

	cluster.rwLock.Lock()
	defer cluster.rwLock.Unlock()

	if cluster.closed {
		return errors.New("update: cluster has been closed")
	}

	t := time.Now()
	cluster.updateTime = t

	for addr, ranges := range slots {
		n, ok := cluster.nodes[addr]
		if !ok {
			n = cluster.newNode(addr)
		}

		for _, r := range ranges {
			for j := int(r.start); j <= int(r.end); j++ {
				cluster.slots[j] = n
			}
		}

		n.updateTime = t
		cluster.nodes[addr] = n
	}

	// shrink
	for addr, n := range cluster.nodes {
		if n.updateTime != t {
			n.shutdown()

			delete(cluster.nodes, addr)
		}
	}

	return nil
}

// refresh reloads the topology, asking the preferred node first, then every other known node, and finally the
// start nodes: when a master is replaced its address may be new, and the start nodes (typically a DNS name
// that follows the cluster) are the way back in.
func (cluster *Cluster) refresh(prefer *redisNode) error {
	cluster.refreshMu.Lock()
	defer cluster.refreshMu.Unlock()

	cluster.rwLock.Lock()
	cluster.refreshAttempt = time.Now()
	cluster.rwLock.Unlock()

	tried := map[string]bool{}

	var lastErr error

	candidates := make([]*redisNode, 0, 4)
	if prefer != nil {
		candidates = append(candidates, prefer)
	}

	cluster.rwLock.RLock()
	for _, n := range cluster.nodes {
		if n != prefer {
			candidates = append(candidates, n)
		}
	}
	cluster.rwLock.RUnlock()

	for _, n := range candidates {
		tried[n.address] = true

		if lastErr = cluster.update(n); lastErr == nil {
			return nil
		}
	}

	for _, addr := range cluster.seeds {
		if tried[addr] {
			continue
		}

		n := cluster.newNode(addr)
		lastErr = cluster.update(n)

		// the seed node is not part of the cluster's node set: do not leave its pooled connection behind
		n.shutdown()

		if lastErr == nil {
			return nil
		}
	}

	if lastErr == nil {
		lastErr = errors.New("no nodes to ask")
	}

	return lastErr
}

// refreshIfStale refreshes unless the topology was refreshed less than maxAge ago.
func (cluster *Cluster) refreshIfStale(maxAge time.Duration) error {
	cluster.rwLock.RLock()
	fresh := time.Since(cluster.updateTime) < maxAge
	cluster.rwLock.RUnlock()

	if fresh {
		return nil
	}

	return cluster.refresh(nil)
}

func (cluster *Cluster) handleUpdate() {
	for {
		var msg updateMesg

		select {
		case <-cluster.done:
			return
		case msg = <-cluster.updateList:
		}

		// space refreshes out: whatever else is reported meanwhile is covered by this one
		cluster.rwLock.RLock()
		wait := minUpdateInterval - time.Since(cluster.refreshAttempt)
		cluster.rwLock.RUnlock()

		if wait > 0 {
			select {
			case <-cluster.done:
				return
			case <-time.After(wait):
			}
		}

		if err := cluster.refresh(msg.node); err != nil {
			log.Printf("handleUpdate: %v\n", err)
		}
	}
}

// inform asks the update routine to refresh the topology; it never blocks.
func (cluster *Cluster) inform(node *redisNode) {
	mesg := updateMesg{
		node:      node,
		movedTime: time.Now(),
	}

	select {
	case cluster.updateList <- mesg:
		// Push update message, no more to do.
	default:
		// A refresh is already requested, just carry on.
	}
}

func (cluster *Cluster) getNodeByAddr(addr string) (*redisNode, error) {
	cluster.rwLock.RLock()
	defer cluster.rwLock.RUnlock()

	if cluster.closed {
		return nil, fmt.Errorf("getNodeByAddr: cluster has been closed")
	}

	node, ok := cluster.nodes[addr]
	if !ok {
		return nil, fmt.Errorf("getNodeByAddr: %s not found", addr)
	}

	return node, nil
}

func (cluster *Cluster) getNodeByKey(arg interface{}) (*redisNode, error) {
	key, err := key(arg)
	if err != nil {
		return nil, fmt.Errorf("getNodeByKey: invalid key %v", arg)
	}

	slot := hash(key)

	cluster.rwLock.RLock()
	defer cluster.rwLock.RUnlock()

	if cluster.closed {
		return nil, fmt.Errorf("getNodeByKey: cluster has been closed")
	}

	node := cluster.slots[slot]
	if node == nil {
		return nil, fmt.Errorf("getNodeByKey: %s[%d] no node found", key, slot)
	}

	return node, nil
}

// key renders an argument used as a key exactly as writeCommand sends it, so the slot is computed from the
// text the server sees.
func key(arg interface{}) (string, error) {
	switch arg := arg.(type) {
	case int:
		return strconv.FormatInt(int64(arg), 10), nil
	case int8:
		return strconv.FormatInt(int64(arg), 10), nil
	case int16:
		return strconv.FormatInt(int64(arg), 10), nil
	case int32:
		return strconv.FormatInt(int64(arg), 10), nil
	case int64:
		return strconv.FormatInt(arg, 10), nil
	case uint:
		return strconv.FormatUint(uint64(arg), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(arg), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(arg), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(arg), 10), nil
	case uint64:
		return strconv.FormatUint(arg, 10), nil
	case float32:
		return strconv.FormatFloat(float64(arg), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(arg, 'g', -1, 64), nil
	case string:
		return arg, nil
	case []byte:
		return string(arg), nil
	default:
		return "", fmt.Errorf("key: unknown type %T", arg)
	}
}

func hash(key string) uint16 {
	var s, e int
	for s = 0; s < len(key); s++ {
		if key[s] == '{' {
			break
		}
	}

	if s == len(key) {
		return crc16(key) & (kClusterSlots - 1)
	}

	for e = s + 1; e < len(key); e++ {
		if key[e] == '}' {
			break
		}
	}

	if e == len(key) || e == s+1 {
		return crc16(key) & (kClusterSlots - 1)
	}

	return crc16(key[s+1:e]) & (kClusterSlots - 1)
}
