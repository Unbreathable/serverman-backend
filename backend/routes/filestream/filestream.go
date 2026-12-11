package filestream

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"

	"github.com/Liphium/lutil"
	websocket_transporter "github.com/Liphium/neoroute/transporter/websocket/v2"
	"github.com/Liphium/neoroute/v2"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/objects"
	"github.com/Unbreathable/serverman-backend/blockbucket"
)

type Data struct {
	vm  *blockbucket.VersionManager
	str objects.Storage
}

// For now:
// - Connecting should create a new server directory based on a variable in the path
// - Only one connection to the same directory should be possible (multiple instances ignored)

var log = lutil.NewLogger("filestream")

func CreateTransporter() (http.HandlerFunc, *websocket_transporter.Transporter[Data]) {
	router := neoroute.NewRouter(neoroute.Config[Data]{
		ErrorHandler: localization.NeoErrorHandler[Data](log),
	})

	router.Route("versions_since", VersionsSince)
	router.RouteNoRequest("versions_all", VersionsAll)

	dataDir, err := filepath.Abs(os.Getenv("DATA_DIRECTORY"))
	if err != nil {
		lutil.Fatal(log, "data directory not found", "dir", os.Getenv("DATA_DIRECTORY"))
	}

	return websocket_transporter.NewTransporter(router, websocket_transporter.Config[Data]{
		HandshakeFunc: func(r *http.Request) (Data, bool) {
			var data Data

			// TODO: Auth (verify access to the server)

			id := r.URL.Query().Get("id")
			if id == "" || len(id) > 100 {
				return data, false
			}
			serverDir := filepath.Join(dataDir, fmt.Sprintf("server-%s", id))

			var err error
			data.vm, err = blockbucket.NewVersionManager(filepath.Join(serverDir, "versions.db"))
			if err != nil {
				log.Error("version manager creation failed", "server", id, "err", err)
				return data, false
			}
			data.str, err = objects.NewBadgerStorage(filepath.Join(serverDir, "objects"))
			if err != nil {
				log.Error("storage creation failed", "server", id, "err", err)
				return data, false
			}

			return data, true
		},
	})
}
