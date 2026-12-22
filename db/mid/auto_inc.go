package mid

import (
	"fmt"

	"gopkg.in/mgo.v2"
	"gopkg.in/mgo.v2/bson"
)

var field = &Field{
	ID:         "seq",
	Collection: "_id",
}

type Field struct {
	ID         string
	Collection string
}

// 如果不设置，则用默认设置
func SetFieldName(id, collection string) {
	field.ID = id
	field.Collection = collection
}

// 使collection 为 name 的 id 自增 1 并返回当前 id 的值
func AutoInc(c *mgo.Collection, name string) (id int, err error) {
	return incr(c, name, 1)
}

// 批量申请一段id
func ApplyBatchIDs(c *mgo.Collection, name string, amount int) (id int, err error) {
	return incr(c, name, amount)
}

func incr(c *mgo.Collection, name string, step int) (id int, err error) {
	result := make(map[string]any)
	change := mgo.Change{
		Update:    bson.M{"$inc": bson.M{field.ID: step}},
		Upsert:    true,
		ReturnNew: true,
	}
	_, err = c.Find(bson.M{field.Collection: name}).Apply(change, result)
	if err != nil {
		return
	}
	id, ok := result[field.ID].(int)
	if ok {
		return
	}
	id64, ok := result[field.ID].(int64)
	if !ok {
		err = fmt.Errorf("%s is ont int or int64", field.ID)
		return
	}
	id = int(id64)
	return
}
