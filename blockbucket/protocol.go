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
