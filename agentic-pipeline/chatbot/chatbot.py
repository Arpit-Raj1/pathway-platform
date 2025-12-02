import os
import asyncio
import pymongo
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

    #userid and token logic goes here
    chat_history = ""
    #Get user prefernces from db
    user_preferences = ""
    try:
        while True:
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
        pass
    except Exception as e:
        import traceback
        print("Exception in generate_response:", repr(e))
        traceback.print_exc()

    #Update user preferences here
    #new_user_preferences = generate_preferences(chat_history,user_preferences)
    #Write new user_preferences to database
    #print(new_user_preferences)    

    


        
            

