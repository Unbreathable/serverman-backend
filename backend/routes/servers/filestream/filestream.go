package filestream

import (
	"net/http"

	"github.com/Liphium/lutil"
	websocket_transporter "github.com/Liphium/neoroute/transporter/websocket/v2"
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
)

var log = lutil.NewLogger("filestream")

type Data struct {
	OwnToken string
	Server   *servers.Server
}

// CreateTransporter builds the filestream Neoroute WebSocket transporter.
//
// mgr may be nil when only building the transporter for schema generation.
func CreateTransporter(mgr *servers.ServerManager) (http.HandlerFunc, *websocket_transporter.Transporter[Data]) {
	router := neoroute.NewRouter(neoroute.Config[Data]{
		ErrorHandler: localization.NeoErrorHandler[Data](log),
	})

	router.Route("versions_since", VersionsSince)
	router.RouteNoRequest("versions_all", VersionsAll)
	router.RoutePing("disconnect", Disconnect)

	return websocket_transporter.NewTransporter(router, websocket_transporter.Config[Data]{
		HandshakeFunc: func(r *http.Request) (Data, bool) {
			// TODO: Auth (verify access to the server)

			id := r.URL.Query().Get("id")
			if id == "" || len(id) > 100 || mgr == nil {
				return Data{}, false
			}

			server, err := mgr.GetOrOpen(id)
			if err != nil {
				log.Error("server storage open failed", "server", id, "err", err)
				return Data{}, false
			}

			return Data{
				Server: server,
			}, true
		},
	})
}
