from flask import Flask,redirect,url_for
from datetime import datetime,date
import pymongo

#Create flask name
app = Flask(__name__)

#Create a new database 
client = pymongo.MongoClient("mongodb+srv://velorafinhelp_db_user:GdZmXc6puFfhCUzT@velora.bfeozvt.mongodb.net/marketAnalyst")
db = client["marketAnalyst"]
col = db["topics"]

#Basic routing
@app.route('/research/<topic>')
def retrieve_topic(topic):
    #Clean the topic
    topic = topic.strip()
    topic = topic.upper()
    query = {'title':topic}
    #Search if query already exists
    result = col.find_one(query)
    if result:
        return result['content']
    else:
        last_update = datetime(2005, 9, 3, 0, 0)
        row = {"title":topic,"content":"NOT GENERATED","last_update":last_update}
        col.insert_one(row)
        return row['content']

if __name__ == '__main__':
    app.run(debug=True)