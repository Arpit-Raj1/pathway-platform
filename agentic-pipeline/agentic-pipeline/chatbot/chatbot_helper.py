import os
import asyncio
from ..segraph.segraph import SEGraph
from datetime import datetime,date
from langchain_openai import ChatOpenAI
from langchain_google_genai import ChatGoogleGenerativeAI
#Create the model
api_key = os.getenv("OPENAI_API_KEY")
if not api_key:
    print("[CHATBOT]API key has not been set")
    exit()
        
model = ChatOpenAI(model="gpt-4.1",temperature=0.2,api_key=api_key)

async def generate_response(query:str,chat_history:str,user_preferences:str,deep_research:bool):
    if(deep_research):
        agent = SEGraph(model,1,2,max_tokens=1024)
        await agent.ainit()
    else:
        agent = SEGraph(model,0,1,max_tokens=1024)
        await agent.ainit()
    prompt =    f'''
                You are an intelligent financial assistant for a personal finance platform.
                INPUTS:
                query: "{query}"
                chat_history: "{chat_history}"
                user_preferences: "{user_preferences}"

                TASK:
                Using all the information above, generate the best possible answer to the user's latest query.
                Follow the platform rules:
                - Maintain context from chat_history.
                - Personalize using user_preferences.
                - Offer general, safe financial guidance.
                - Keep responses clear, concise, and structured.
                - Add a short disclaimer when discussing investments.

                OUTPUT:
                Provide the assistant's final response to the user based on the query. Try to be as helpful and informative as possible.
                '''
    result = await agent.invoke(prompt)
    return result[0]

def generate_preferences(chat_history:str,old_user_preferences:str):
    prompt = f"""
                You are an assistant model. Your task is to analyze user messages to extract both financial and general user preferences.

                Inputs:

                Chat History:
                {chat_history}

                Old User Preferences:
                {old_user_preferences}

                Your job:

                1. Carefully read the chat history and identify any new or updated preferences of any type.
                This includes financial and general categories.

                2. Determine if the chat history contains any new preference signals.

                3. If no new or updated preferences are found, output EXACTLY the following with no modifications and no JSON wrapper:
                {old_user_preferences}

                4. If new or updated preferences are found, output ONLY a JSON object with the changed fields. 
                Do NOT include any unchanged preferences.

                Output Rules:
                - If something changed, output ONLY a JSON object. Example:
                {{
                    "tone": "more formal",
                    "risk_tolerance": "low"
                }}

                - If nothing changed, output EXACTLY:
                {old_user_preferences}

                CRITICAL:
                Output ONLY ONE of these:
                1. The unchanged old_user_preferences string
                OR
                2. A JSON object with new/updated preferences.

                Do NOT provide explanations, summaries, or reasoning. Output only the final result.
            """
    response = model.invoke(prompt)
    return response.content

