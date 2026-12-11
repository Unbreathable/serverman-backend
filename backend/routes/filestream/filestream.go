package filestream

import (
	"net/http"

	"github.com/Liphium/lutil"
	websocket_transporter "github.com/Liphium/neoroute/transporter/websocket/v2"
	"github.com/Liphium/neoroute/v2"
)

var log = lutil.NewLogger("filestream")

func CreateTransporter() (http.HandlerFunc, *websocket_transporter.Transporter[neoroute.NoData]) {

	router := neoroute.NewRouter(neoroute.Config[neoroute.NoData]{
		ErrorHandler: func(err error, c *neoroute.Ctx[neoroute.NoData]) string {
			return "Something went wrong!"
		},
	})

	return websocket_transporter.NewTransporter(router, websocket_transporter.Config[neoroute.NoData]{
		HandshakeFunc: func(r *http.Request) (neoroute.NoData, bool) {
			// TODO: Auth
			return neoroute.NoData{}, true
		},
	})
}
