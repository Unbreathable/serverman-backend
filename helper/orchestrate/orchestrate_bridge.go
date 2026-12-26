package orchestrate

import (
	"errors"
	"fmt"
	"net"
	"time"

	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/bridge"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

const bridgeDialTimeout = 2 * time.Second

var errBridgeClosed = errors.New("bridge closed")

type hostBridgeConn struct {
	id      string
	tcpConn net.Conn
	buf     *bridge.BridgeBuffer
	sendSeq uint8
}

func (o *Orchestrate) StartBridge() {
	pgo.Allow(connector.PermOnBridgeAborted)
	pgo.AllowLib("sync", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Liphium/neoroute/client/sdk/v2")
	pgo.Allow(connector.PermOnBridgePacket)

	o.bridgeMu.Lock()
	o.bridgeClosed = false
	if o.bridgeConns == nil {
		o.bridgeConns = make(map[string]*hostBridgeConn)
	}
	o.bridgeMu.Unlock()

	o.conn.OnBridgePacket(func(c *client.Ctx, data blockbucket.BridgePacketEvent) {
		if data.ID == nil {
			return
		}
		bc, err := o.getOrDialBridgeConn(*data.ID)
		if err != nil {
			if !errors.Is(err, errBridgeClosed) {
				log.Warn("bridge dial failed", "id", *data.ID, "err", err)
				_ = o.conn.SendBridgeTerminate(blockbucket.BridgeCloseRequest{ID: *data.ID})
			}
			return
		}
		if err := bc.buf.Push(data.Seq, data.Packet); err != nil {
			o.removeBridgeConn(bc.id, true)
		}
	})

	o.conn.OnBridgeAborted(func(c *client.Ctx, data blockbucket.BridgeAbortedEvent) {
		o.removeBridgeConn(data.ID, false)
	})
}

func (o *Orchestrate) getOrDialBridgeConn(id string) (*hostBridgeConn, error) {
	pgo.AllowLib("sync", "net", "github.com/Unbreathable/serverman-backend/helper/bridge")

	o.bridgeMu.Lock()
	defer o.bridgeMu.Unlock()

	if o.bridgeClosed {
		return nil, errBridgeClosed
	}
	if bc, ok := o.bridgeConns[id]; ok {
		return bc, nil
	}

	o.procMu.Lock()
	port := o.port
	o.procMu.Unlock()

	tcpConn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), bridgeDialTimeout)
	if err != nil {
		return nil, err
	}

	bc := &hostBridgeConn{
		id:      id,
		tcpConn: tcpConn,
		buf:     bridge.NewBridgeBuffer(tcpConn),
	}
	o.bridgeConns[id] = bc

	go o.readBridgeConn(bc)
	return bc, nil
}

func (o *Orchestrate) readBridgeConn(bc *hostBridgeConn) {
	pgo.Allow(connector.PermSendBridgeSend, connector.PermSendBridgeTerminate)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Liphium/neoroute/client/sdk/v2")

	buf := make([]byte, 64*1024)
	for {
		n, err := bc.tcpConn.Read(buf)
		if err != nil {
			o.removeBridgeConn(bc.id, true)
			return
		}

		bc.sendSeq = blockbucket.NextBridgeSeq(bc.sendSeq)
		if err := o.conn.SendBridgeSend(blockbucket.BridgeSendRequest{
			ID:     &bc.id,
			Seq:    bc.sendSeq,
			Packet: buf[:n],
		}); err != nil {
			o.removeBridgeConn(bc.id, true)
			return
		}
	}
}

func (o *Orchestrate) removeBridgeConn(id string, sendTerminate bool) {
	pgo.Allow(connector.PermSendBridgeTerminate)
	pgo.AllowLib("sync", "github.com/Unbreathable/serverman-backend/helper/bridge", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Liphium/neoroute/client/sdk/v2")

	o.bridgeMu.Lock()
	bc, ok := o.bridgeConns[id]
	if ok {
		delete(o.bridgeConns, id)
	}
	o.bridgeMu.Unlock()

	if !ok {
		return
	}
	_ = bc.buf.Close()
	if sendTerminate {
		_ = o.conn.SendBridgeTerminate(blockbucket.BridgeCloseRequest{ID: id})
	}
}

func (o *Orchestrate) closeBridge() {
	pgo.AllowLib("sync", "github.com/Unbreathable/serverman-backend/helper/bridge")

	o.bridgeMu.Lock()
	o.bridgeClosed = true
	conns := o.bridgeConns
	o.bridgeConns = nil
	o.bridgeMu.Unlock()

	for _, bc := range conns {
		_ = bc.buf.Close()
	}
}
