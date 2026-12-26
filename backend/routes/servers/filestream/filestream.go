package filestream

import (
	"net/http"
	"uuid"

	"github.com/Liphium/lutil"
	websocket_transporter "github.com/Liphium/neoroute/transporter/websocket/v2"
	"github.com/Liphium/neoroute/v2"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/backend/util"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

var log = lutil.NewLogger("filestream")

type Data struct {
	OwnToken      string
	Server        *servers.Server
	BridgeAdapter neoroute.Adapter
}

func ensureBridgeAdapter(session *neoroute.Session[Data]) (Data, error) {
	pgo.AllowLib("sync")
	var data Data
	var adaptErr error
	session.UpdateData(func(d *Data) {
		if d.BridgeAdapter == nil {
			d.BridgeAdapter, adaptErr = session.Adapt()
		}
		data = *d
	})
	return data, adaptErr
}

// CreateTransporter builds the filestream Neoroute WebSocket transporter.
//
// mgr may be nil when only building the transporter for schema generation.
func CreateTransporter(mgr *servers.ServerManager, a *auth.Auth) (http.HandlerFunc, *websocket_transporter.Transporter[Data]) {
	pgo.AllowLib(
		"internal/abi",
		"sync",
		"github.com/Liphium/neoroute/v2",
	)
	router := neoroute.NewRouter(neoroute.Config[Data]{
		ErrorHandler: localization.NeoErrorHandler[Data](log),
	})

	router.Route("versions_since", VersionsSince)
	router.RouteNoRequest("versions_all", VersionsAll)
	router.RouteOkNoRequest("start_hosting", StartHosting)
	router.RouteOkNoRequest("stop_hosting", StopHosting)
	router.RouteOkNoRequest("server_ready", ServerReady)

	router.RouteNoResponse("bridge_send", SendToBridge)
	router.RouteNoResponse("bridge_terminate", TerminateBridge)
	router.RouteNoResponse("bridge_abort", AbortBridge)

	handler, transporter := websocket_transporter.NewTransporter(router, websocket_transporter.Config[Data]{
		HandshakeFunc: func(r *http.Request) (Data, bool) {
			if a == nil || mgr == nil {
				return Data{}, false
			}
			id := r.URL.Query().Get("id")
			if id == "" || len(id) > 100 {
				return Data{}, false
			}

			// Do auth if we are in production
			if !util.IsDev() {
				accountID, err := a.IsValidAccount(r.URL.Query().Get("auth-token"))
				if err != nil {
					return Data{}, false
				}

				serverUUID, err := uuid.Parse(id)
				if err != nil {
					return Data{}, false
				}

				if err := mgr.Services.DB.
					WithContext(r.Context()).
					Where("server_id = ? AND account_id = ?", serverUUID, accountID).
					First(&servers.ServerMember{}).Error; err != nil {
					return Data{}, false
				}
			}

			server, err := mgr.GetOrOpen(id)
			if err != nil {
				log.Error("server storage open failed", "server", id, "err", err)
				return Data{}, false
			}

			token := r.URL.Query().Get("token")
			return Data{
				OwnToken: token,
				Server:   server,
			}, true
		},
		EnterNetworkFunc: func(session *neoroute.Session[Data]) {
			a, err := session.Adapt()
			if err != nil {
				log.Error("session adapt failed", "err", err)
				session.Disconnect()
				return
			}

			// Register the user on the server
			data := session.Data()
			var hosted, waiting bool
			data.OwnToken, hosted, waiting = data.Server.OnConnect(data.OwnToken, a)
			session.SetData(data)

			// Tell the user the current hosting state
			_ = data.Server.Events.Send(data.OwnToken, servers.CreateWelcomeEvent(blockbucket.WelcomeEvent{
				Token:   data.OwnToken,
				Hosted:  hosted,
				Waiting: waiting,
			}))
		},
		DisconnectHandler: func(session *neoroute.Session[Data]) {
			data := session.Data()
			data.Server.OnDisconnect(session.Id(), data.OwnToken)
		},
	})
	transporter.AddEventRegistry(servers.ServerEvents)
	return handler, transporter
}
