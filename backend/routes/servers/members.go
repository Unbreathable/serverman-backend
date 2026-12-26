package servers

import (
	"errors"
	"net/http"

	"github.com/Liphium/pgo"
	"github.com/Unbreathable/serverman-backend/backend/internal/auth"
	"github.com/Unbreathable/serverman-backend/backend/internal/localization"
	"github.com/Unbreathable/serverman-backend/backend/internal/servers"
	"github.com/labstack/echo/v4"
	"gorm.io/gorm"
)

type MemberAddRequest struct {
	Name string `json:"name"`
}

type MemberAddResponse struct {
	ID string `json:"id"`
}

func addMember(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "github.com/Unbreathable/serverman-backend/backend/internal/localization", "gorm.io/gorm", "net/http", "uuid")
		var req MemberAddRequest
		if err := c.Bind(&req); err != nil {
			return localization.ErrInvalidRequest.Base(err)
		}
		if req.Name == "" || len(req.Name) > 100 {
			return localization.ErrInvalidRequest
		}

		member, err := checkMember(mgr, c)
		if err != nil {
			return err
		}

		var account auth.Account
		if err := mgr.Services.DB.WithContext(c.Request().Context()).Transaction(func(tx *gorm.DB) error {
			pgo.AllowLib("gorm.io/gorm")
			if err := tx.Where("username = ?", req.Name).First(&account).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return localization.ErrAccountNotFound
				}
				return err
			}

			return tx.Create(&servers.ServerMember{
				AccountID: account.ID,
				ServerID:  member.ServerID,
			}).Error
		}); err != nil {
			return err
		}

		return c.JSON(http.StatusOK, MemberAddResponse{
			ID: account.ID.String(),
		})
	}
}

func removeMember(mgr *servers.ServerManager) echo.HandlerFunc {
	return func(c echo.Context) error {
		pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "gorm.io/gorm", "net/http")
		memberId := c.Param("memberId")
		if memberId == "" {
			return localization.ErrInvalidRequest
		}
		member, err := checkMember(mgr, c)
		if err != nil {
			return err
		}

		if err := mgr.Services.DB.WithContext(c.Request().Context()).
			Where("account_id = ? AND server_id = ?", memberId, member.ServerID).
			Delete(&servers.ServerMember{}).Error; err != nil {
			return err
		}

		return c.NoContent(http.StatusOK)
	}
}

func checkMember(mgr *servers.ServerManager, c echo.Context) (servers.ServerMember, error) {
	pgo.AllowLib("github.com/Unbreathable/serverman-backend/backend/internal/auth", "gorm.io/gorm", "net/http")
	var member servers.ServerMember
	if err := mgr.Services.DB.
		WithContext(c.Request().Context()).
		Where("server_id = ? AND account_id = ?", c.Param("id"), auth.AccountUUID(c)).
		Joins("Server").First(&member).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return member, localization.ErrNotYourServer
		}
		return member, err
	}
	if member.Server.OwnerID != member.AccountID {
		return member, localization.ErrNotYourServer
	}

	return member, nil
}
