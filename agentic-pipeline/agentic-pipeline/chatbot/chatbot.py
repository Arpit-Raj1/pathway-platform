import os
import asyncio
import pymongo
import requests
from pydantic import BaseModel, ValidationError
from datetime import datetime,date
from langchain_openai import ChatOpenAI
from langchain_google_genai import ChatGoogleGenerativeAI
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from ..segraph.segraph import SEGraph
from .chatbot_helper import generate_response,generate_preferences

app = FastAPI()

'''
Initially:- Token, UserId, Query
'''

class UserMessage(BaseModel):
    token: str
    userid: str
    query: str 

@app.websocket("/ws")
async def websocket_endpoint(websocket:WebSocket):
    await websocket.accept()

    raw_handshake = await websocket.receive_text() 
    try:
        handshake = UserMessage.model_validate_json(raw_handshake)
    except ValidationError as e:
        await websocket.send_json({"error":"Invalid input","details":e.errors()})
        await websocket.close(code=1007)
        return
    
    #Get the data
    user_id = handshake.userid
    token = handshake.token
    query = handshake.query

    #Access the database
    client = pymongo.MongoClient("mongodb+srv://velorafinhelp_db_user:GdZmXc6puFfhCUzT@velora.bfeozvt.mongodb.net/preferences")
    db = client["preferences"]
    col = db["user_preferences"]  
    # secret = os.getenv("CHATBOT_SECRET_KEY") #ADD SECRET HERE
   
    # url = os.getenv("BACKEND_URL") + "/validate"
    # response = requests.post(url,headers={"x-chatbot-secret": secret},json={"sessionToken": token, "userId": user_id})

    
    # data = response.json()
    # if data.get("valid") is True:
    #     print("The Session is valid")
    # else:
    #     print("Invalid Session")
    #     websocket.close(code=1008)
    #     return 
    
    chat_len =0 
    chat_history = ""
    #Get user prefernces from db
    query = {'user_id':user_id}
    #Search if query already exists
    result = col.find_one(query)
    if result:
        user_preferences = result['preferences']
        print(f"Received preferences for {user_id}")
    else:
        user_preferences = ""
    print("User preferences : ",user_preferences)
    try:
        while True:
            chat_len+=1
            print(query)
            chat_history += f"Human: {query}\n"
            response = await generate_response(query,chat_history,user_preferences,False)
            chat_history += f"AI: {response}\n"
            await websocket.send_json({"response":response})
            raw = await websocket.receive_text() 
            try:
                message = UserMessage.model_validate_json(raw)
            except ValidationError as e:
                await websocket.send_json({"error":"Invalid input","details":e.errors()})
                await websocket.close(code=1007)
                return
            query = message.query


    except WebSocketDisconnect:
        if(chat_len>=1):
            new_user_preferences = generate_preferences(chat_history,user_preferences)
            dbquery = {"user_id":user_id}
            newvalue = {"$set":{"preferences":new_user_preferences}}
            col.update_one(dbquery,newvalue,upsert=True)
            print(f"Written {new_user_preferences}")
                                                                                    
    except Exception as e:
        import traceback
        print("Exception in generate_response:", repr(e))
        traceback.print_exc()

 

        
            

