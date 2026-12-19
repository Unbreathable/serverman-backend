package blockbucket

//go:generate msgp

//msgp:tuple VersionsSinceRequest
type VersionsSinceRequest struct {
	Since uint64 `msg:"since"`
}

//msgp:tuple VersionsSinceResponse
type VersionsSinceResponse struct {
	Versions []Version `msg:"versions"`
}

//msgp:tuple DisconnectedEvent
type DisconnectedEvent struct{}

//msgp:tuple ReconnectedEvent
type ReconnectedEvent struct{}

//msgp:tuple ExpiredEvent
type ExpiredEvent struct{}

//msgp:tuple ServerReadyEvent
type ServerReadyEvent struct{}

//msgp:tuple HostingStartedEvent
type HostingStartedEvent struct{}

//msgp:tuple WelcomeEvent
type WelcomeEvent struct {
	Hosted  bool   `msg:"hosted"`
	Waiting bool   `msg:"waiting"`
	Token   string `msg:"token"`
}

// NextBridgeSeq returns the next rotating sequence number (wrapping 255 -> 0).
func NextBridgeSeq(seq uint8) uint8 {
	return seq + 1
}

//msgp:tuple BridgePacketEvent
type BridgePacketEvent struct {
	ID     *string `msg:"id"` // Only set in packets to the PC hosting the server
	Seq    uint8   `msg:"seq"`
	Packet []byte  `msg:"packet"`
}

//msgp:tuple BridgeTerminatedEvent
type BridgeTerminatedEvent struct{}

//msgp:tuple BridgeAbortedEvent
type BridgeAbortedEvent struct {
	ID string `msg:"id"`
}

//msgp:tuple BridgeSendRequest
type BridgeSendRequest struct {
	ID     *string `msg:"id"` // Only the PC hosting the server has to send this
	Seq    uint8   `msg:"seq"`
	Packet []byte  `msg:"packet"`
}

//msgp:tuple BridgeCloseRequest
type BridgeCloseRequest struct {
	ID string `msg:"id"` // The id of the connection you want to close
}

//msgp:tuple BatchGetRequest
type BatchGetRequest struct {
	Keys []BlobKey `msg:"keys"`
}

//msgp:tuple BatchSetResponse
type BatchSetResponse struct {
	Versions []Version `msg:"versions"`
}
