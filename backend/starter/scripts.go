package starter

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
	"uuid"

	"github.com/Liphium/magic/v4/mconfig"
	"github.com/Liphium/magic/v4/mrunner"
	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/Unbreathable/serverman-backend/backend/internal/services"
	"gorm.io/gorm"
	"resty.dev/v3"
)

type CreateAccountArgs struct {
	Username string `prompt:"Username" validate:"required"`
	UUID     string `prompt:"UUID (leave empty for random)"`
}

func CreateAccount(args CreateAccountArgs) (auth.Account, error) {
	pgo.AllowLib("log/slog", "os", "uuid", "github.com/Unbreathable/serverman-backend/backend/internal/services", "gorm.io/driver/postgres", "gorm.io/gorm")
	svcs := services.Connect()

	id := uuid.New()
	if strings.TrimSpace(args.UUID) != "" {
		parsed, err := uuid.Parse(strings.TrimSpace(args.UUID))
		if err != nil {
			return auth.Account{}, fmt.Errorf("invalid uuid: %w", err)
		}
		id = parsed
	}

	account := auth.Account{
		ID:       id,
		Username: strings.TrimSpace(args.Username),
	}
	if err := svcs.DB.Create(&account).Error; err != nil {
		return auth.Account{}, err
	}

	fmt.Printf("Created account %s (%s)\n", account.Username, account.ID)
	return account, nil
}

type CreateSessionArgs struct {
	Account string `prompt:"Account username or UUID" validate:"required"`
}

func CreateSession(args CreateSessionArgs) (string, error) {
	pgo.AllowLib("log/slog", "os", "uuid", "github.com/Unbreathable/serverman-backend/backend/internal/services", "gorm.io/driver/postgres", "gorm.io/gorm", "resty.dev/v3")
	svcs := services.Connect()

	account, err := resolveAccount(svcs.DB, args.Account)
	if err != nil {
		return "", err
	}

	client := resty.New().SetBaseURL(fmt.Sprintf("http://localhost:%s", os.Getenv("PORT")))
	defer client.Close()

	var ch struct {
		Challenge string `json:"challenge"`
		Token     string `json:"token"`
	}
	resp, err := client.R().
		SetBody(map[string]string{"uuid": account.ID.String()}).
		SetResult(&ch).
		Post("/auth/challenge")
	if err != nil {
		return "", fmt.Errorf("request challenge: %w", err)
	}
	if resp.StatusCode() != http.StatusOK {
		return "", fmt.Errorf("request challenge failed (%d): %s", resp.StatusCode(), resp.String())
	}

	var confirm struct {
		Token string `json:"token"`
	}
	resp, err = client.R().
		SetBody(map[string]string{
			"uuid":     account.ID.String(),
			"username": account.Username,
			"token":    ch.Token,
		}).
		SetResult(&confirm).
		Post("/auth/confirm")
	if err != nil {
		return "", fmt.Errorf("confirm challenge: %w", err)
	}
	if resp.StatusCode() != http.StatusOK {
		return "", fmt.Errorf("confirm challenge failed (%d): %s", resp.StatusCode(), resp.String())
	}

	fmt.Printf("Session token for %s (%s):\n%s\n", account.Username, account.ID, confirm.Token)
	return confirm.Token, nil
}

type CreateServerArgs struct {
	Name  string `prompt:"Server name" validate:"required"`
	Owner string `prompt:"Owner UUID or username" validate:"required"`
}

func CreateServer(args CreateServerArgs) (servers.ServerRecord, error) {
	pgo.AllowLib("log/slog", "os", "uuid", "github.com/Unbreathable/serverman-backend/backend/internal/services", "gorm.io/driver/postgres", "gorm.io/gorm")
	svcs := services.Connect()

	owner, err := resolveAccount(svcs.DB, args.Owner)
	if err != nil {
		return servers.ServerRecord{}, err
	}

	var server servers.ServerRecord
	if err := svcs.DB.Transaction(func(tx *gorm.DB) error {
		pgo.AllowLib("time", "gorm.io/gorm")
		server = servers.ServerRecord{
			Name:    strings.TrimSpace(args.Name),
			OwnerID: owner.ID,
		}
		if err := tx.Create(&server).Error; err != nil {
			return err
		}
		return tx.Create(&servers.ServerMember{
			ServerID:   server.ID,
			AccountID:  owner.ID,
			LastJoined: time.Now(),
		}).Error
	}); err != nil {
		return servers.ServerRecord{}, err
	}

	fmt.Printf("Created server %q (%s) owned by %s\n", server.Name, server.ID, owner.Username)
	return server, nil
}

type AddMemberArgs struct {
	ServerID string `prompt:"Server ID (UUID)" validate:"required"`
	Account  string `prompt:"Account UUID or username" validate:"required"`
}

func AddMember(args AddMemberArgs) error {
	pgo.AllowLib("log/slog", "os", "time", "uuid", "github.com/Unbreathable/serverman-backend/backend/internal/services", "gorm.io/driver/postgres", "gorm.io/gorm")
	svcs := services.Connect()

	serverID, err := uuid.Parse(strings.TrimSpace(args.ServerID))
	if err != nil {
		return fmt.Errorf("invalid server uuid: %w", err)
	}

	account, err := resolveAccount(svcs.DB, args.Account)
	if err != nil {
		return err
	}

	if err := svcs.DB.Create(&servers.ServerMember{
		ServerID:   serverID,
		AccountID:  account.ID,
		LastJoined: time.Now(),
	}).Error; err != nil {
		return err
	}

	fmt.Printf("Added %s (%s) to server %s\n", account.Username, account.ID, serverID)
	return nil
}

func Wipe(runner *mrunner.Runner) error {
	pgo.AllowLib("os", "path/filepath", "github.com/Liphium/magic/v4/mrunner")
	if err := runner.RunInstruction(mconfig.InstructionReset); err != nil {
		return err
	}

	dataDir := os.Getenv("DATA_DIRECTORY")
	if dataDir != "" {
		absDir, err := filepath.Abs(dataDir)
		if err != nil {
			return err
		}
		matches, err := filepath.Glob(filepath.Join(absDir, "server-*"))
		if err != nil {
			return err
		}
		for _, match := range matches {
			if err := os.RemoveAll(match); err != nil {
				return err
			}
		}
	}

	fmt.Println("Wiped database and server data directories")
	return nil
}

func resolveAccount(db *gorm.DB, query string) (auth.Account, error) {
	pgo.AllowLib("uuid", "gorm.io/gorm")
	q := strings.TrimSpace(query)
	var account auth.Account

	if id, err := uuid.Parse(q); err == nil {
		if err := db.Where("id = ?", id).First(&account).Error; err != nil {
			return account, fmt.Errorf("account %s not found: %w", id, err)
		}
		return account, nil
	}

	if err := db.Where("username = ?", q).First(&account).Error; err != nil {
		return account, fmt.Errorf("account %q not found: %w", q, err)
	}
	return account, nil
}
