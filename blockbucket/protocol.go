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

//msgp:tuple TokenGeneratedEvent
type TokenGeneratedEvent struct {
	Token string `msg:"token"`
}

//msgp:tuple WelcomeEvent
type WelcomeEvent struct {
	Hosted bool   `msg:"hosted"`
	Token  string `msg:"token"`
}

//msgp:tuple BatchGetRequest
type BatchGetRequest struct {
	Keys []string `msg:"keys"`
}

//msgp:tuple BatchSetResponse
type BatchSetResponse struct {
	Versions []Version `msg:"versions"`
}
