package servers

import (
	"slices"

	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

func (s *Server) OpenBridge(adapter neoroute.Adapter) {
	s.BridgeRegistry.Register("root", adapter)
}

func (s *Server) CloseBridge() {
	s.BridgeRegistry.UnregisterAll()
}

func (s *Server) SendToBridge(id *string, ownId, ownToken string, seq uint8, packet []byte, adapter neoroute.Adapter) error {
	s.lockMu.RLock()
	if id != nil && ownToken != s.lockToken {
		s.lockMu.RUnlock()
		return localization.ErrBridgeForbidden
	}
	s.lockMu.RUnlock()

	// Register the adapter for the guy if not there
	if !slices.Contains(s.BridgeRegistry.GetAdapters(), ownId) {
		s.BridgeRegistry.Register(ownId, adapter)
	}

	// Send to root or to the specific adapter if id is provided
	if id != nil {
		return s.BridgeRegistry.Send(*id, CreateBridgePacketEvent(&blockbucket.BridgePacketEvent{
			ID:     new("root"),
			Seq:    seq,
			Packet: packet,
		}))
	} else {
		return s.BridgeRegistry.Send("root", CreateBridgePacketEvent(&blockbucket.BridgePacketEvent{
			ID:     &ownId,
			Seq:    seq,
			Packet: packet,
		}))
	}
}

func (s *Server) AbortBridgeConn(ownId string) error {
	if !slices.Contains(s.BridgeRegistry.GetAdapters(), ownId) {
		return nil
	}

	s.BridgeRegistry.Unregister(ownId)
	return s.BridgeRegistry.Send("root", CreateBridgeAbortedEvent(blockbucket.BridgeAbortedEvent{
		ID: ownId,
	}))
}

func (s *Server) TerminateBridgeConn(ownToken string, id string) error {
	s.lockMu.RLock()
	if ownToken != s.lockToken {
		s.lockMu.RUnlock()
		return localization.ErrBridgeForbidden
	}
	s.lockMu.RUnlock()

	err := s.BridgeRegistry.Send(id, CreateBridgeTerminatedEvent(blockbucket.BridgeTerminatedEvent{}))
	s.BridgeRegistry.Unregister(id)
	return err
}
