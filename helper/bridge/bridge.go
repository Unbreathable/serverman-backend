package bridge

import (
	"errors"
	"io"
	"net"
	"sync"

	client "github.com/Liphium/neoroute/client/sdk/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/blockbucket"
	"github.com/Unbreathable/serverman-backend/helper/connector"
)

type Bridge struct {
	mu            sync.Mutex
	port          uint
	listener      net.Listener
	conn          net.Conn
	sendSeq       uint8
	receiveBuffer *BridgeBuffer
	onClose       func(error)
	closed        bool

	connector *connector.FileStreamConnector
}

func StartBridge(conn *connector.FileStreamConnector, onClose func(error)) (*Bridge, error) {
	pgo.AllowLib("net")

	// Listen on a random port until it works
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}

	b := &Bridge{
		port:      uint(listener.Addr().(*net.TCPAddr).Port),
		listener:  listener,
		onClose:   onClose,
		connector: conn,
	}

	go func() {
		tcpConn, err := listener.Accept()
		_ = listener.Close()
		if err != nil {
			b.closeWithErr(err, false)
			return
		}

		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			_ = tcpConn.Close()
			return
		}
		b.conn = tcpConn
		b.receiveBuffer = NewBridgeBuffer(tcpConn)
		b.mu.Unlock()

		b.handleConnection(tcpConn)
	}()
	return b, nil
}

func (b *Bridge) Port() uint {
	return b.port
}

func (b *Bridge) handleConnection(tcpConn net.Conn) {
	pgo.Allow(connector.PermOnBridgePacket, connector.PermOnBridgeTerminated, connector.PermSendBridgeSend, connector.PermSendBridgeAbort)
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Liphium/neoroute/client/sdk/v2")

	// Write anything from the server straight into the connection
	b.connector.OnBridgePacket(func(c *client.Ctx, data blockbucket.BridgePacketEvent) {
		if err := b.receiveBuffer.Push(data.Seq, data.Packet); err != nil {
			b.closeWithErr(err, true)
		}
	})
	b.connector.OnBridgeTerminated(func(c *client.Ctx, _ blockbucket.BridgeTerminatedEvent) {
		b.closeWithErr(nil, false)
	})

	buffer := make([]byte, 64*1024)
	for {
		n, err := tcpConn.Read(buffer)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				err = nil
			}
			b.closeWithErr(err, true)
			return
		}

		// Actually send the packet
		b.sendSeq = blockbucket.NextBridgeSeq(b.sendSeq)
		if err := b.connector.SendBridgeSend(blockbucket.BridgeSendRequest{
			ID:     nil,
			Seq:    b.sendSeq,
			Packet: buffer[:n],
		}); err != nil {
			b.closeWithErr(err, true)
			return
		}
	}
}

func (b *Bridge) Close() {
	pgo.Allow(connector.PermSendBridgeAbort)
	b.closeWithErr(nil, true)
}

func (b *Bridge) closeWithErr(err error, sendAbort bool) {
	pgo.Allow(connector.PermSendBridgeAbort)
	pgo.AllowLib("sync", "github.com/Unbreathable/serverman-backend/blockbucket", "github.com/Unbreathable/serverman-backend/helper/connector", "github.com/Liphium/neoroute/client/sdk/v2")

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	listener := b.listener
	recvBuf := b.receiveBuffer
	tcpConn := b.conn
	onClose := b.onClose
	conn := b.connector
	b.mu.Unlock()

	if listener != nil {
		_ = listener.Close()
	}
	if recvBuf != nil {
		_ = recvBuf.Close()
	} else if tcpConn != nil {
		_ = tcpConn.Close()
	}
	if sendAbort && conn != nil {
		_ = conn.SendBridgeAbort(blockbucket.BridgeAbortedEvent{})
	}
	if onClose != nil {
		onClose(err)
	}
}
