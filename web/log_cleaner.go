package web

import (
	"time"

	mgo "gopkg.in/mgo.v2"
	"gopkg.in/mgo.v2/bson"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

func RunLogCleaner(cleanPeriod, expiration time.Duration) (closeCh chan struct{}) {
	t := time.NewTicker(cleanPeriod)
	closeCh = make(chan struct{})
	go func() {
		for {
			select {
			case <-t.C:
				cleanupLogs(expiration)
			case <-closeCh:
				return
			}
		}
	}()

	return
}

func cleanupLogs(expiration time.Duration) {
	err := cronsun.GetDb().WithC(cronsun.CollJobLog, func(c *mgo.Collection) error {
		_, err := c.RemoveAll(bson.M{"$or": []bson.M{
			{"$and": []bson.M{
				{cleanupField: bson.M{"$exists": true}},
				{cleanupField: bson.M{"$lte": time.Now()}},
			}},
			{"$and": []bson.M{
				{cleanupField: bson.M{"$exists": false}},
				{"endTime": bson.M{"$lte": time.Now().Add(-expiration)}},
			}},
		}})

		return err
	})
	if err != nil {
		log.Errorf("[Cleaner] Failed to remove expired logs: %s", err.Error())
		return
	}
}
