package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/hurisheng/go-futu-api"
	"github.com/hurisheng/go-futu-api/pb/trdcommon"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	address := os.Getenv("FUTU_OPEND_ADDR")
	if address == "" {
		address = ":11111"
	}
	clientID := os.Getenv("FUTU_CLIENT_ID")
	if clientID == "" {
		clientID = "go-futu-listener"
	}
	tradePwd := os.Getenv("FUTU_TRADE_PWD")

	api := futuapi.NewFutuAPI()
	api.SetClientInfo(clientID, 1)
	api.SetRecvNotify(true)

	if err := api.Connect(ctx, address); err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer api.Close(ctx)

	if tradePwd != "" {
		if err := api.UnlockTrade(ctx, true, tradePwd, false, trdcommon.SecurityFirm_SecurityFirm_FutuSecurities); err != nil {
			log.Fatalf("unlock trade failed: %v", err)
		}
	}

	accounts, err := api.GetAccList(ctx, trdcommon.TrdCategory_TrdCategory_Unknown, nil)
	if err != nil {
		log.Fatalf("get account list failed: %v", err)
	}

	var accIDs []uint64
	for _, acc := range accounts {
		accIDs = append(accIDs, acc.GetAccID())
	}
	if len(accIDs) == 0 {
		log.Fatal("no trading accounts returned by OpenD")
	}

	if err := api.SubscribeTrd(ctx, accIDs); err != nil {
		log.Fatalf("subscribe trading push failed: %v", err)
	}

	orderCh, err := api.UpdateOrder(ctx)
	if err != nil {
		log.Fatalf("register order update push failed: %v", err)
	}

	log.Printf("listening for order updates on %d accounts ...", len(accIDs))

	for {
		select {
		case <-ctx.Done():
			log.Println("context canceled, exit")
			return
		case update, ok := <-orderCh:
			if !ok {
				log.Println("order update channel closed")
				return
			}
			log.Printf("order update: ret=%d, err=%s, data=%v", update.GetRetType(), update.GetRetMsg(), update.GetS2C())
		}
	}
}
