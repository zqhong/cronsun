package db

import (
	"net/url"
	"strings"
	"time"

	"gopkg.in/mgo.v2"
	"gopkg.in/mgo.v2/bson"
)

type Config struct {
	Hosts []string
	// AuthSource Specify the database name associated with the user’s credentials.
	// authSource defaults to the database specified in the connection string.
	AuthSource string
	UserName   string
	Password   string
	Database   string
	Timeout    time.Duration // second
}

type Mdb struct {
	*Config
	*mgo.Session
}

func NewMdb(c *Config) (*Mdb, error) {
	m := &Mdb{
		Config: c,
	}
	if err := m.connect(); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Mdb) connect() error {
	// connectionString: [mongodb://][user:pass@]host1[:port1][,host2[:port2],...][/database][?options]
	// via: https://docs.mongodb.com/manual/reference/connection-string/
	connectionString := strings.Join(m.Hosts, ",")
	if m.UserName != "" && m.Password != "" {
		connectionString = m.UserName + ":" + url.QueryEscape(m.Password) + "@" + connectionString
	}

	if m.Database != "" {
		connectionString += "/" + m.Database
	}

	if m.AuthSource != "" {
		connectionString += "?authSource=" + m.AuthSource
	}

	session, err := mgo.DialWithTimeout(connectionString, m.Timeout)
	if err != nil {
		return err
	}

	m.Session = session
	return nil
}

func (m *Mdb) WithC(collection string, job func(*mgo.Collection) error) error {
	s := m.New()
	err := job(s.DB(m.Database).C(collection))
	s.Close()
	return err
}

func (m *Mdb) Upsert(collection string, selector, change any) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		_, err := c.Upsert(selector, change)
		return err
	})
}

func (m *Mdb) Insert(collection string, data ...any) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.Insert(data...)
	})
}

func (m *Mdb) FindID(collection string, id, result any) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.Find(bson.M{"_id": id}).One(result)
	})
}

func (m *Mdb) FindOne(collection string, query, result any) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.Find(query).One(result)
	})
}

func (m *Mdb) RemoveID(collection string, id any) error {
	return m.WithC(collection, func(c *mgo.Collection) error {
		return c.RemoveId(id)
	})
}
