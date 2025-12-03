#Searches the MongoDB and updates values based on the last time it was updated
import os
import pymongo
import threading
import time
import asyncio
from datetime import datetime,date
from langchain_openai import ChatOpenAI
from langchain_google_genai import ChatGoogleGenerativeAI
from ..segraph.segraph import SEGraph

UPDATE_TIME = 3.0
lock = threading.Lock()

#A synchronous wrapper 
def background_update_wrapper(col, topic, processed, model, lock):
    asyncio.run(background_update(col, topic, processed, model, lock))

#Upgrading using a thread
async def background_update(col,topic,processed,model,lock):
    with lock:
        processed[topic] = True
    try:
        print(f"Updating {topic}")
        query = f"Give the user a detailed analysis on {topic}. It should be well researched with useful data"
        graph = SEGraph(model,2,2)
        await graph.ainit()
        response = await graph.invoke(query)

        dbquery = {"title":topic}
        newvalue = {"$set":{"content":response[2],"last_update":datetime.now()}}

        col.update_one(dbquery,newvalue)

        with lock:
            processed[topic]=False
    except Exception as e:
        print(f"EXCEPTION OCCURED WHILE UPDATING {topic}")
        processed[topic]=False #No longer processing it
        
if __name__ == "__main__":
    #Map of things currently being processed 
    processed = dict()

    #Access the database
    client = pymongo.MongoClient("mongodb+srv://velorafinhelp_db_user:GdZmXc6puFfhCUzT@velora.bfeozvt.mongodb.net/marketAnalyst")
    db = client["marketAnalyst"]
    col = db["topics"]  
    ch = 1
    if(ch==1):
        api_key = os.getenv("OPENAI_API_KEY")
        if not api_key:
            print("API key has not been set")
            exit()
        
        model = ChatOpenAI(model="gpt-4.1",temperature=0.2,api_key=api_key)
    else:
        api_key = os.getenv("GEMINI_API_KEY")
        if not api_key:
            print("API key has not been set")
            exit()
        model = ChatGoogleGenerativeAI(
            model ="gemini-2.0-flash",
            google_api_key=api_key,
            temperature=0.3,
            )
 
    while True:
        #Go thru entire database
        threads = []
        print("STARTING")
        for entry in col.find():
            last_update = entry["last_update"]
            time_dif = datetime.now() - last_update
            hour_diff = time_dif.total_seconds()/3600.0
            print(entry['title'],hour_diff)
            if(hour_diff>UPDATE_TIME):#Once every 3 hours 
                topic = entry['title']
                '''
                if(topic not in processed or processed[topic]==False):                    
                    t = threading.Thread(target=background_update_wrapper,args=(col,topic,processed,model,lock))
                    threads.append(t)
                '''
                background_update_wrapper(col,topic,processed,model,lock)
        #Start each thread (For parallel processing)
        #for t in threads:
        #    t.start()
        #NO join because we dont wait for threads to end
        time.sleep(1)


