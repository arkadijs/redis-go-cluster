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
	"fmt"
	"strings"
)

// Batch pack multiple commands, which should be supported by Do method.
type Batch struct {
	cluster *Cluster
	batches []nodeBatch
	index   []int
}

type nodeBatch struct {
	node *redisNode
	cmds []nodeCommand
	next int // index of the next reply to hand out

	err  error
	done chan int
}

type nodeCommand struct {
	cmd   string
	args  []interface{}
	reply interface{}
	err   error
}

// NewBatch create a new batch to pack mutiple commands.
func (cluster *Cluster) NewBatch() *Batch {
	return &Batch{
		cluster: cluster,
		batches: make([]nodeBatch, 0),
		index:   make([]int, 0),
	}
}

// Put add a redis command to batch, DO NOT put MGET/MSET/MSETNX.
func (batch *Batch) Put(cmd string, args ...interface{}) error {
	if len(args) < 1 {
		return fmt.Errorf("Put: no key found in args")
	}

	if c := strings.ToUpper(cmd); c == "MGET" || c == "MSET" || c == "MSETNX" {
		return fmt.Errorf("Put: %s not supported", cmd)
	}

	node, err := batch.cluster.getNodeByKey(args[0])
	if err != nil {
		return fmt.Errorf("Put: %v", err)
	}

	var i int
	for i = 0; i < len(batch.batches); i++ {
		if batch.batches[i].node == node {
			batch.batches[i].cmds = append(batch.batches[i].cmds,
				nodeCommand{cmd: cmd, args: args})

			batch.index = append(batch.index, i)
			break
		}
	}

	if i == len(batch.batches) {
		batch.batches = append(batch.batches,
			nodeBatch{
				node: node,
				cmds: []nodeCommand{{cmd: cmd, args: args}},
				done: make(chan int)})
		batch.index = append(batch.index, i)
	}

	return nil
}

// RunBatch execute commands in batch simutaneously. If multiple commands are
// directed to the same node, they will be merged and sent at once using pipeling.
// A command answered with MOVED or ASK (the topology changed) is run again on its own, following the redirect.
func (cluster *Cluster) RunBatch(bat *Batch) ([]interface{}, error) {
	for i := range bat.batches {
		go doBatch(&bat.batches[i])
	}

	for i := range bat.batches {
		<-bat.batches[i].done
	}

	var replies []interface{}

	for _, i := range bat.index {
		nb := &bat.batches[i]
		if nb.err != nil {
			return nil, nb.err
		}

		nc := nb.cmds[nb.next]
		nb.next++

		reply := nc.reply

		switch checkReply(reply) {
		case kRespMove, kRespAsk, kRespConnTimeout:
			cluster.inform(nb.node)

			var err error
			if reply, err = cluster.doKeyed(nc.cmd, nc.args...); err != nil {
				return nil, err
			}
		}

		replies = append(replies, reply)
	}

	return replies, nil
}

func doBatch(batch *nodeBatch) {
	defer func() { batch.done <- 1 }()

	conn, err := batch.node.getConn()
	if err != nil {
		batch.err = err

		return
	}

	for i := range batch.cmds {
		if err = conn.send(batch.cmds[i].cmd, batch.cmds[i].args...); err != nil {
			// an unsupported argument leaves a half-written command in the buffer: never flush that
			batch.err = err
			conn.shutdown()

			return
		}
	}

	if err = conn.flush(); err != nil {
		batch.err = err
		conn.shutdown()

		return
	}

	for i := range batch.cmds {
		reply, err := conn.receive()
		if err != nil {
			batch.err = err
			conn.shutdown()

			return
		}

		batch.cmds[i].reply, batch.cmds[i].err = reply, err
	}

	batch.node.releaseConn(conn)
}
