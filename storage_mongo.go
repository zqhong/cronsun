package cronsun

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	mgo "gopkg.in/mgo.v2"
	"gopkg.in/mgo.v2/bson"

	"github.com/shunfei/cronsun/db"
	"github.com/shunfei/cronsun/log"
)

const (
	mongoNodeIDField  = "_id"
	mongoOperIn       = "$in"
	mongoFieldCleanup = "cleanup"
)

func mapMgoNotFound(err error) error {
	if errors.Is(err, mgo.ErrNotFound) {
		return ErrNotFound
	}
	return err
}

// mongoNodeStore 是 NodeStore 的 MongoDB 实现。
type mongoNodeStore struct {
	db *db.Mdb
}

func newMongoNodeStore(d *db.Mdb) *mongoNodeStore {
	return &mongoNodeStore{db: d}
}

func (s *mongoNodeStore) Get(ctx context.Context, id string) (*Node, error) {
	node := new(Node)
	err := s.db.FindID(CollNode, id, &node)
	if err != nil {
		return nil, mapMgoNotFound(err)
	}
	return node, nil
}

func (s *mongoNodeStore) List(ctx context.Context) ([]*Node, error) {
	var nodes []*Node
	err := s.db.WithC(CollNode, func(c *mgo.Collection) error {
		return c.Find(nil).All(&nodes)
	})
	return nodes, err
}

func (s *mongoNodeStore) Upsert(ctx context.Context, node *Node) error {
	return s.db.Upsert(CollNode, bson.M{mongoNodeIDField: node.ID}, node)
}

func (s *mongoNodeStore) Delete(ctx context.Context, id string) error {
	err := s.db.WithC(CollNode, func(c *mgo.Collection) error {
		return c.Remove(bson.M{mongoNodeIDField: id})
	})
	return mapMgoNotFound(err)
}

func (s *mongoNodeStore) IsAlive(ctx context.Context, id string) (bool, error) {
	n := 0
	err := s.db.WithC(CollNode, func(c *mgo.Collection) error {
		var e error
		n, e = c.Find(bson.M{mongoNodeIDField: id, "alived": true}).Count()
		return e
	})
	return n > 0, err
}

type mongoJobLog struct {
	ID        bson.ObjectId `bson:"_id,omitempty"`
	JobID     string        `bson:"jobId"`
	JobGroup  string        `bson:"jobGroup"`
	User      string        `bson:"user"`
	Name      string        `bson:"name"`
	Node      string        `bson:"node"`
	Hostname  string        `bson:"hostname"`
	IP        string        `bson:"ip"`
	Command   string        `bson:"command,omitempty"`
	Output    string        `bson:"output,omitempty"`
	Success   bool          `bson:"success"`
	BeginTime time.Time     `bson:"beginTime"`
	EndTime   time.Time     `bson:"endTime"`
	Cleanup   time.Time     `bson:"cleanup,omitempty"`
}

type mongoJobLatestLog struct {
	ID        bson.ObjectId `bson:"_id,omitempty"`
	JobID     string        `bson:"jobId"`
	JobGroup  string        `bson:"jobGroup"`
	User      string        `bson:"user"`
	Name      string        `bson:"name"`
	Node      string        `bson:"node"`
	Hostname  string        `bson:"hostname"`
	IP        string        `bson:"ip"`
	Command   string        `bson:"command,omitempty"`
	Output    string        `bson:"output,omitempty"`
	Success   bool          `bson:"success"`
	BeginTime time.Time     `bson:"beginTime"`
	EndTime   time.Time     `bson:"endTime"`
	Cleanup   time.Time     `bson:"cleanup,omitempty"`
	RefLogID  string        `bson:"refLogId,omitempty"`
}

func jobLogFromMongo(rec mongoJobLog) *JobLog {
	return &JobLog{
		ID:        rec.ID.Hex(),
		JobID:     rec.JobID,
		JobGroup:  rec.JobGroup,
		User:      rec.User,
		Name:      rec.Name,
		Node:      rec.Node,
		Hostname:  rec.Hostname,
		IP:        rec.IP,
		Command:   rec.Command,
		Output:    rec.Output,
		Success:   rec.Success,
		BeginTime: rec.BeginTime,
		EndTime:   rec.EndTime,
		Cleanup:   rec.Cleanup,
	}
}

func jobLogToMongo(l *JobLog) (mongoJobLog, error) {
	var id bson.ObjectId
	switch {
	case l.ID == "":
		id = bson.NewObjectId()
	case bson.IsObjectIdHex(l.ID):
		id = bson.ObjectIdHex(l.ID)
	default:
		return mongoJobLog{}, fmt.Errorf("invalid job log id %q", l.ID)
	}
	return mongoJobLog{
		ID:        id,
		JobID:     l.JobID,
		JobGroup:  l.JobGroup,
		User:      l.User,
		Name:      l.Name,
		Node:      l.Node,
		Hostname:  l.Hostname,
		IP:        l.IP,
		Command:   l.Command,
		Output:    l.Output,
		Success:   l.Success,
		BeginTime: l.BeginTime,
		EndTime:   l.EndTime,
		Cleanup:   l.Cleanup,
	}, nil
}

func jobLatestLogFromMongo(rec mongoJobLatestLog) *JobLatestLog {
	logID := rec.RefLogID
	if logID == "" && rec.ID != "" {
		logID = rec.ID.Hex()
	}
	latest := &JobLatestLog{RefLogID: logID}
	latest.JobLog = JobLog{
		ID:        logID,
		JobID:     rec.JobID,
		JobGroup:  rec.JobGroup,
		User:      rec.User,
		Name:      rec.Name,
		Node:      rec.Node,
		Hostname:  rec.Hostname,
		IP:        rec.IP,
		Command:   rec.Command,
		Output:    rec.Output,
		Success:   rec.Success,
		BeginTime: rec.BeginTime,
		EndTime:   rec.EndTime,
		Cleanup:   rec.Cleanup,
	}
	return latest
}

func buildJobLogQuery(filter JobLogFilter) bson.M {
	query := bson.M{}
	textSearch := make([]bson.M, 0, len(filter.Hostnames)+len(filter.Names))

	appendText := func(field string, keywords []string) {
		for _, k := range keywords {
			k = strings.TrimSpace(k)
			if k == "" {
				continue
			}
			textSearch = append(textSearch, bson.M{
				field: bson.M{"$regex": bson.RegEx{Pattern: k, Options: "i"}},
			})
		}
	}
	appendText("hostname", filter.Hostnames)
	appendText("name", filter.Names)

	if len(filter.IPs) > 0 {
		query["ip"] = bson.M{mongoOperIn: filter.IPs}
	}
	if len(filter.JobIDs) > 0 {
		query["jobId"] = bson.M{mongoOperIn: filter.JobIDs}
	}
	if !filter.Begin.IsZero() {
		query["beginTime"] = bson.M{"$gte": filter.Begin}
	}
	if !filter.EndExclusive.IsZero() {
		query["endTime"] = bson.M{"$lt": filter.EndExclusive}
	}
	if filter.FailedOnly {
		query["success"] = false
	}
	if len(textSearch) > 0 {
		query["$or"] = textSearch
	}
	return query
}

func jobLogListSkipLimit(opts LogListOptions) (skip, limit int) {
	page := max(opts.Page, 1)
	limit = opts.PageSize
	if limit < 1 {
		limit = 50
	}
	return (page - 1) * limit, limit
}

func jobLogListSort(opts LogListOptions) string {
	if opts.Order == SortDesc {
		return "-beginTime"
	}
	return "beginTime"
}

var selectForJobLogList = bson.M{"command": 0, "output": 0}

// mongoJobLogStore 是 JobLogStore 的 MongoDB 实现。
type mongoJobLogStore struct {
	db *db.Mdb
}

func newMongoJobLogStore(d *db.Mdb) *mongoJobLogStore {
	return &mongoJobLogStore{db: d}
}

func (s *mongoJobLogStore) Get(ctx context.Context, id string) (*JobLog, error) {
	if !bson.IsObjectIdHex(id) {
		return nil, ErrInvalidID
	}
	var rec mongoJobLog
	err := s.db.FindID(CollJobLog, bson.ObjectIdHex(id), &rec)
	if err != nil {
		return nil, mapMgoNotFound(err)
	}
	return jobLogFromMongo(rec), nil
}

func (s *mongoJobLogStore) List(ctx context.Context, filter JobLogFilter, opts LogListOptions) (list []*JobLog, total int, err error) {
	query := buildJobLogQuery(filter)
	skip, limit := jobLogListSkipLimit(opts)
	sortBy := jobLogListSort(opts)

	err = s.db.WithC(CollJobLog, func(c *mgo.Collection) error {
		count, e := c.Find(query).Count()
		if e != nil {
			return e
		}
		total = count
		var recs []mongoJobLog
		if loadErr := c.Find(query).Select(selectForJobLogList).Sort(sortBy).Skip(skip).Limit(limit).All(&recs); loadErr != nil {
			return loadErr
		}
		list = make([]*JobLog, len(recs))
		for i := range recs {
			list[i] = jobLogFromMongo(recs[i])
		}
		return nil
	})
	return list, total, err
}

func (s *mongoJobLogStore) ListLatest(ctx context.Context, filter JobLogFilter, opts LogListOptions) (list []*JobLatestLog, total int, err error) {
	query := buildJobLogQuery(filter)
	skip, limit := jobLogListSkipLimit(opts)
	sortBy := jobLogListSort(opts)

	err = s.db.WithC(CollJobLatestLog, func(c *mgo.Collection) error {
		count, e := c.Find(query).Count()
		if e != nil {
			return e
		}
		total = count
		var recs []mongoJobLatestLog
		if loadErr := c.Find(query).Select(selectForJobLogList).Sort(sortBy).Skip(skip).Limit(limit).All(&recs); loadErr != nil {
			return loadErr
		}
		list = make([]*JobLatestLog, len(recs))
		for i := range recs {
			list[i] = jobLatestLogFromMongo(recs[i])
		}
		return nil
	})
	return list, total, err
}

func (s *mongoJobLogStore) LatestByJobIDs(ctx context.Context, jobIDs []string) (m map[string]*JobLatestLog, err error) {
	m = make(map[string]*JobLatestLog)
	if len(jobIDs) == 0 {
		return m, nil
	}

	var recs []mongoJobLatestLog
	err = s.db.WithC(CollJobLatestLog, func(c *mgo.Collection) error {
		return c.Find(bson.M{"jobId": bson.M{mongoOperIn: jobIDs}}).
			Select(selectForJobLogList).Sort("beginTime").All(&recs)
	})
	if err != nil {
		return nil, err
	}

	for i := range recs {
		latest := jobLatestLogFromMongo(recs[i])
		m[latest.JobID] = latest
	}
	return m, nil
}

func (s *mongoJobLogStore) Create(ctx context.Context, l *JobLog) error {
	rec, err := jobLogToMongo(l)
	if err != nil {
		return err
	}
	l.ID = rec.ID.Hex()

	var firstErr error
	if err := s.db.Insert(CollJobLog, rec); err != nil {
		log.Errorf(err.Error())
		firstErr = err
	}

	latest := mongoJobLatestLog{
		JobID:     rec.JobID,
		JobGroup:  rec.JobGroup,
		User:      rec.User,
		Name:      rec.Name,
		Node:      rec.Node,
		Hostname:  rec.Hostname,
		IP:        rec.IP,
		Command:   rec.Command,
		Output:    rec.Output,
		Success:   rec.Success,
		BeginTime: rec.BeginTime,
		EndTime:   rec.EndTime,
		Cleanup:   rec.Cleanup,
		RefLogID:  rec.ID.Hex(),
	}
	selector := bson.M{
		"node":     rec.Node,
		"hostname": rec.Hostname,
		"ip":       rec.IP,
		"jobId":    rec.JobID,
		"jobGroup": rec.JobGroup,
	}
	if err := s.db.Upsert(CollJobLatestLog, selector, latest); err != nil {
		log.Errorf(err.Error())
		if firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *mongoJobLogStore) Cleanup(ctx context.Context, now time.Time, expiration time.Duration) error {
	return s.db.WithC(CollJobLog, func(c *mgo.Collection) error {
		_, err := c.RemoveAll(bson.M{"$or": []bson.M{
			{"$and": []bson.M{
				{mongoFieldCleanup: bson.M{"$exists": true}},
				{mongoFieldCleanup: bson.M{"$lte": now}},
			}},
			{"$and": []bson.M{
				{mongoFieldCleanup: bson.M{"$exists": false}},
				{"endTime": bson.M{"$lte": now.Add(-expiration)}},
			}},
		}})
		return err
	})
}

func (s *mongoJobLogStore) UpdateNodeRefs(ctx context.Context, update LogNodeRefUpdate) error {
	set := bson.M{}
	if update.NewNodeID != "" {
		set["node"] = update.NewNodeID
	}
	if update.Hostname != "" {
		set["hostname"] = update.Hostname
	}
	if update.IP != "" {
		set["ip"] = update.IP
	}
	if len(set) == 0 {
		return nil
	}

	selector := bson.M{"node": update.OldNodeID}
	change := bson.M{"$set": set}
	err1 := s.db.WithC(CollJobLog, func(c *mgo.Collection) error {
		_, err := c.UpdateAll(selector, change)
		return err
	})
	err2 := s.db.WithC(CollJobLatestLog, func(c *mgo.Collection) error {
		_, err := c.UpdateAll(selector, change)
		return err
	})
	return errors.Join(err1, err2)
}

func (s *mongoJobLogStore) EnsureIndex(ctx context.Context) error {
	return s.db.WithC(CollJobLog, func(c *mgo.Collection) error {
		for _, idx := range []mgo.Index{
			{Key: []string{"beginTime"}},
			{Key: []string{"hostname"}},
			{Key: []string{"ip"}},
		} {
			if err := c.EnsureIndex(idx); err != nil {
				return err
			}
		}
		return nil
	})
}

type mongoAccount struct {
	ID           bson.ObjectId `bson:"_id"`
	Role         Role          `bson:"role"`
	Email        string        `bson:"email"`
	Password     string        `bson:"password"`
	Salt         string        `bson:"salt"`
	Status       UserStatus    `bson:"status"`
	Session      string        `bson:"session"`
	Unchangeable bool          `bson:"unchangeable"`
	CreateTime   time.Time     `bson:"createTime"`
}

func accountFromMongo(rec mongoAccount) *Account {
	return &Account{
		ID:           rec.ID.Hex(),
		Role:         rec.Role,
		Email:        rec.Email,
		Password:     rec.Password,
		Salt:         rec.Salt,
		Status:       rec.Status,
		Session:      rec.Session,
		Unchangeable: rec.Unchangeable,
		CreateTime:   rec.CreateTime,
	}
}

// mongoAccountStore 是 AccountStore 的 MongoDB 实现。
type mongoAccountStore struct {
	db *db.Mdb
}

func newMongoAccountStore(d *db.Mdb) *mongoAccountStore {
	return &mongoAccountStore{db: d}
}

func (s *mongoAccountStore) List(ctx context.Context, query AccountQuery) ([]*Account, error) {
	filter := bson.M{}
	if query.Role != 0 {
		filter["role"] = query.Role
	}
	if query.Status != 0 {
		filter["status"] = query.Status
	}

	var recs []mongoAccount
	err := s.db.WithC(CollAccount, func(c *mgo.Collection) error {
		return c.Find(filter).All(&recs)
	})
	if err != nil {
		return nil, err
	}

	list := make([]*Account, len(recs))
	for i := range recs {
		list[i] = accountFromMongo(recs[i])
	}
	return list, nil
}

func (s *mongoAccountStore) GetByEmail(ctx context.Context, email string) (*Account, error) {
	var rec mongoAccount
	err := s.db.FindOne(CollAccount, bson.M{accountEmailField: email}, &rec)
	if err != nil {
		return nil, mapMgoNotFound(err)
	}
	return accountFromMongo(rec), nil
}

func (s *mongoAccountStore) Create(ctx context.Context, account *Account) error {
	if account.ID == "" {
		account.ID = bson.NewObjectId().Hex()
	} else if !bson.IsObjectIdHex(account.ID) {
		return fmt.Errorf("invalid account id %q", account.ID)
	}
	if account.CreateTime.IsZero() {
		account.CreateTime = time.Now()
	}
	rec := mongoAccount{
		ID:           bson.ObjectIdHex(account.ID),
		Role:         account.Role,
		Email:        account.Email,
		Password:     account.Password,
		Salt:         account.Salt,
		Status:       account.Status,
		Session:      account.Session,
		Unchangeable: account.Unchangeable,
		CreateTime:   account.CreateTime,
	}
	return s.db.Insert(CollAccount, rec)
}

func (s *mongoAccountStore) Update(ctx context.Context, email string, update AccountUpdate) error {
	set := bson.M{}
	if update.Email != nil {
		set[accountEmailField] = *update.Email
	}
	if update.Role != nil {
		set["role"] = *update.Role
	}
	if update.Status != nil {
		set["status"] = *update.Status
	}
	if update.Password != nil {
		set["password"] = *update.Password
	}
	if update.Salt != nil {
		set["salt"] = *update.Salt
	}
	if update.Session != nil {
		set["session"] = *update.Session
	}
	if len(set) == 0 {
		return nil
	}

	err := s.db.WithC(CollAccount, func(c *mgo.Collection) error {
		return c.Update(bson.M{accountEmailField: email}, bson.M{"$set": set})
	})
	return mapMgoNotFound(err)
}

func (s *mongoAccountStore) Ban(ctx context.Context, email string) error {
	status := UserBanned
	return s.Update(ctx, email, AccountUpdate{Status: &status})
}

func (s *mongoAccountStore) EnsureIndex(ctx context.Context) error {
	return s.db.WithC(CollAccount, func(c *mgo.Collection) error {
		return c.EnsureIndex(mgo.Index{
			Key:    []string{accountEmailField},
			Unique: true,
		})
	})
}

type mongoStat struct {
	Total     int64  `bson:"total"`
	Successed int64  `bson:"successed"`
	Failed    int64  `bson:"failed"`
	Date      string `bson:"date"`
}

func statFromMongo(rec mongoStat) *StatExecuted {
	return &StatExecuted{
		Total:     rec.Total,
		Successed: rec.Successed,
		Failed:    rec.Failed,
		Date:      rec.Date,
	}
}

// mongoStatStore 是 StatStore 的 MongoDB 实现。
type mongoStatStore struct {
	db *db.Mdb
}

func newMongoStatStore(d *db.Mdb) *mongoStatStore {
	return &mongoStatStore{db: d}
}

func (s *mongoStatStore) JobStat(ctx context.Context) (*StatExecuted, error) {
	var rec mongoStat
	err := s.db.FindOne(CollStat, bson.M{statNameField: "job"}, &rec)
	if err != nil {
		return nil, mapMgoNotFound(err)
	}
	return statFromMongo(rec), nil
}

func (s *mongoStatStore) JobDailyStats(ctx context.Context, begin, end time.Time) ([]*StatExecuted, error) {
	const oneDay = time.Hour * 24
	dateList := make([]string, 0, 8)
	cur := begin
	for {
		dateList = append(dateList, cur.Format("2006-01-02"))
		cur = cur.Add(oneDay)
		if cur.After(end) {
			break
		}
	}

	var recs []mongoStat
	err := s.db.WithC(CollStat, func(c *mgo.Collection) error {
		return c.Find(bson.M{
			statNameField: "job-day",
			"date":        bson.M{mongoOperIn: dateList},
		}).Sort("date").All(&recs)
	})
	if err != nil {
		return nil, err
	}

	list := make([]*StatExecuted, len(recs))
	for i := range recs {
		list[i] = statFromMongo(recs[i])
	}
	return list, nil
}

func (s *mongoStatStore) IncrJobStat(ctx context.Context, date string, success bool) error {
	inc := bson.M{"total": 1}
	if success {
		inc["successed"] = 1
	} else {
		inc["failed"] = 1
	}
	change := bson.M{"$inc": inc}

	err1 := s.db.Upsert(CollStat, bson.M{statNameField: "job-day", "date": date}, change)
	if err1 != nil {
		err1 = fmt.Errorf("increase stat.job %w", err1)
	}
	err2 := s.db.Upsert(CollStat, bson.M{statNameField: "job"}, change)
	if err2 != nil {
		err2 = fmt.Errorf("increase stat.job %w", err2)
	}
	return errors.Join(err1, err2)
}
