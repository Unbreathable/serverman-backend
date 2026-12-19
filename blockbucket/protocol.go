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

//msgp:tuple WelcomeEvent
type WelcomeEvent struct {
	Hosted  bool   `msg:"hosted"`
	Waiting bool   `msg:"waiting"`
	Token   string `msg:"token"`
}

//msgp:tuple BridgePacketEvent
type BridgePacketEvent struct {
	ID     *string `msg:"id"` // Only set in packets to the PC hosting the server
	Seq    int64   `msg:"seq"`
	Packet []byte  `msg:"packet"`
}

//msgp:tuple BridgeTerminatedEvent
type BridgeTerminatedEvent struct{}

//msgp:tuple BridgeSendRequest
type BridgeSendRequest struct {
	ID     *string `msg:"id"` // Only the PC hosting the server has to send this
	Seq    int64   `msg:"seq"`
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
