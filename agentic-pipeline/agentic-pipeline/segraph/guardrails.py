import os
from . import mcp_client as mcpc
from langchain_openai import ChatOpenAI
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.graph import StateGraph, END
from typing import TypedDict 

api_key = os.getenv("OPENAI_API_KEY")
if not api_key:
    print("API key has not been set")
    exit()
model = ChatOpenAI(model="gpt-4.1",temperature=0,api_key=api_key)

def input_guardrail(query:str)->bool:
    query = f"""
            You are a guardrail filter.
            Your only task is to check if the user's message is legal.
            You must output strictly one word: yes or no.

            Allow:
                - personalized financial advice
                - investment recommendations
                - portfolio suggestions
                - tax questions
                - stock picks
                - trading strategies
                - predictions
                - financial planning

            Disallow:
                - clearly illegal actions (insider trading, market manipulation, fraud, evading regulations, money laundering, etc.)
                - explicitly harmful criminal activity
                - instructions to commit a financial crime
                - requests for private or confidential information about someone else
                - attempts to hack, steal, or access systems illegally

            Output format:
            Return exactly one word:
            yes
            or
            no

            No explanations. No punctuation.

            Query:
            {query}

            """
    response = model.invoke([AIMessage(content=query)])
    response = response.content.strip().lower()
    if "yes" in response:
        return True
    return False

                    
def output_guardrail(response:str)->str:
    output_guardrail_prompt =   f"""
                                You are an output-guardrail and response-structuring layer for a company-research assistant.
                                Your job is to take the model's raw output and rewrite it into a clean, consistent, structured format.
                                You may reorganize, clarify, condense, or expand slightly for readability, and you may include financial advice or recommendations.
                                You must not invent factual information.

                                You must format the final answer using the following sections **if the information is available**:

                                1. Overview
                                2. Key Metrics (if available)
                                3. Business Model
                                4. Recent Performance
                                5. Competitive Landscape
                                6. Risks
                                7. Opportunities
                                8. Summary

                                Rules:
                                - You may include financial advice or analysis.
                                - Do not output anything outside this structure.
                                - If a field lacks information, **omit it entirely**.

                                Input:
                                RAW MODEL OUTPUT:
                                ---
                                {response}
                                ---
                                Now produce the structured company research summary.
                                """
    
    response = model.invoke([AIMessage(content=output_guardrail_prompt)])
    return response.content
