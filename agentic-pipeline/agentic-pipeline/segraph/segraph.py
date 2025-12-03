import os
import logging
from . import mcp_client as mcpc
from .guardrails import input_guardrail, output_guardrail
from langchain_openai import ChatOpenAI
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.graph import StateGraph, END
from langsmith import Client
from langsmith.run_helpers import traceable
from typing import TypedDict 
import networkx as nx
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import textwrap
import random
import copy
import json
import asyncio

client = Client()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

#Saves the agent state
class AgentState(TypedDict):
    query: str
    decision: str
    research: str
    answer: str
    node_no:int 
    worker:str

#Tree making helper function
def tree_pos(G,root=0,width=1,vert_loc=0,x_centre=0.5,pos=None,parent=None,depth=0):
    vert_gap = 0.3

    if pos is None:
        pos = {}
    
    children = list(G.successors(root))
    if not children:
        pos[root] = (x_centre,vert_loc)
    else:
        # The diff in x for each child
        eff_width = width * pow(0.4, depth)
        dx = eff_width/len(children)
        x = x_centre - eff_width/2 -dx/2
        for child in children:
            x += dx
            pos = tree_pos(G,child,width,vert_loc-vert_gap,x,pos,root,depth=depth+1)
        pos[root] = (x_centre,vert_loc)
    return pos

#Wrapping lables
def wrap_labels(G,width=20):
    return {n:"\n".join(textwrap.wrap(str(n),width)) for n in G.nodes()}

#Helper function to execute tool calls
async def async_execute_tool_calls(msg: AIMessage, tool_map):
    results = []
    for tool_call in msg.tool_calls:
        tool_name = tool_call['name']  
        if tool_name not in tool_map:
            print(f"Tool {tool_name} not found!")
            continue
        try:
            result = await mcpc.call_tool(tool_name, tool_call['args'])
            print(f"SE GRAPH GOT {result}")
        except Exception as e:
            result = f"Tool error: {e}"
        results.append(ToolMessage(
            content=str(result.content),
            tool_call_id=tool_call['id']
        ))
    return results

def execute_tool_calls(msg: AIMessage, tool_map):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(async_execute_tool_calls(msg, tool_map))
    finally:
        loop.close()

#Decision logic (To subdivide or to start solving)
def decider(state:AgentState,model,depth,max_depth):
    if depth>=max_depth:
        return {'decision':"no"}
    #To minimize 1 prompt... If we have a lot of tokens remove the else
    else:
        return {"decision":"yes"}
    
    '''
    prompt = f"""
            You are a skilled financial research assistant. Your task is to determine whether the following question should be subdivided into smaller, more specific sub-questions to enable a thorough financial analysis or response.

            Question: "{state['query']}"

            Respond with only one word: "yes" if the question should be subdivided, or "no" if it can be answered directly without subdivision. 
            """
    response = model.invoke(prompt,max_tokens=128)

    if 'yes' in response.content.lower():
        return {'decision':"yes"}
    else:
        return {'decision':"no"}
    '''

async def subdivider(state:AgentState,model,depth,max_depth,max_breadth,nodes,edges,answers,color_map,colors,max_tokens,min_tokens,subdivide_tokens):
    prompt =f"""
            You are a skilled financial research analyst. Break down the following query into at most {max_breadth} smaller, well-structured sub-questions that together form a logical plan to fully address the main query.

            Main Query: "{state['query']}"

            Output only the subdivided questions, separated by semicolons (;). Do not include explanations or numbering.
            """

    response = model.invoke(prompt,max_tokens=subdivide_tokens).content
    #Get a list of questions
    questions = response.split(';')
    research = ""
    for question in questions:
        #Generate response for each question
        subgraph = SEGraph(model,max_depth,max_breadth,nodes,edges,answers,color_map,colors,depth+1,max_tokens,min_tokens,subdivide_tokens)
        await subgraph.ainit()
        response = await subgraph.invoke(question)
        child_no = response[1]
        research += " Question "+question+"\n Answer "+response[0]+"\n"
        parent = state['node_no']
        edges.append((parent,child_no))
    return {
    'research': research,
    'decision': 'no',   # so manager/accumulator flow is stable
    'worker': state.get('worker', ''),
    'answer': state.get('answer', ''),
    'node_no': state['node_no']
    }

def manager(state:AgentState,model):
    prompt =f"""
            You are a manager responsible for assigning research tasks. The user has requested information on the following topic:

            "{state['query']}"

            Decide which of the following analysts is best suited to handle this request:
                - Market Analyst: Handles business, finance, and economic topics.
                - Social Analyst: Handles social trends, human behavior, and demographics.
                - Legal Analyst: Handles laws, regulations, and compliance matters.
                - General Financial Analyst: Choose this if two or more of the above analysts would be equally suitable

            Respond with only one option: "Market Analyst", "Social Analyst", "Legal Analyst", or "General Financial Analyst".
            """

    response = model.invoke(prompt,max_tokens=128)
    return {
    'research': state.get('research', ''),
    'decision': 'no',   # so manager/accumulator flow is stable
    'worker': response.content.upper(),
    'answer': state.get('answer', ''),
    'node_no': state['node_no']
    }

def accumulator(state:AgentState,model,curr_tokens,depth,tool_map):
    available_tools = ", ".join(tool_map.keys())
    tool_call_prompt = f"""
        You are a precise and data-driven {state['worker']}. 

        Topic: "{state['query']}"

        Research so far: {state['research']}

        AVAILABLE TOOLS: {available_tools}

        Your goal: Decide which tools to call (if any) to gather specific data for this topic.
        - Only call tools for concrete information you need
        - Output tool calls only - no final answer yet
    """

    prompt = f"""
        You are a precise and data-driven {state['worker']}. 

        Topic:
        "{state['query']}"

        Research so far:
        {state['research']}

        Your goal:
        - Write a concise, factual, and insight-dense answer.
        - Prefer short paragraphs over long ones.
        - Include concrete data, numbers, dates, financial metrics, or examples whenever available.
        - Summarize only what is essential; remove repetition and generic statements.
        - Output only the final answer. No disclaimers, headings, lists, or meta-comments.
        -Eliminate any disclaimers, warnings, or advice about what cannot be provided.


    """
    if depth>=1:
        prompt += "Do not give a heading or define the topic."
    print("STARTING ACCUMULATOR")
    response1 = model.invoke(tool_call_prompt,max_tokens=curr_tokens)
    print("DONE WITH ACCUMULATOR RESPONSE IS",response1)
    print("LLM decided to call:", [tc['name'] for tc in response1.tool_calls])
    tool_results = execute_tool_calls(response1,tool_map)
    print("TOOL RESULTS",tool_results)
    
    response = model.invoke([prompt,response1,*tool_results])
    
    
    print("CURRENT RESPONSE ",response.content)
    return {
    'research': state.get('research', ''),
    'decision': state.get('decision', ''),   # so manager/accumulator flow is stable
    'worker': state.get('worker', ''),
    'answer': response.content,
    'node_no': state['node_no']
    }


class SEGraph:
    
    def __init__(self,model,max_depth,max_breadth,nodes=None,edges=None,answers=None,color_map=None,colors=None,depth=0,max_tokens=2048,min_tokens=512,subdivide_tokens = 512):

        self.depth = depth
        self.max_depth = max_depth
        self.max_breadth = max_breadth
        self.model = model

        #Model definition with token count decay
        self.max_tokens = max_tokens
        self.min_tokens = min_tokens
        self.subdivide_tokens = subdivide_tokens
        tokens_rate = (max_tokens-min_tokens)/max(self.max_depth,1)
        self.curr_tokens = max_tokens - int(tokens_rate*self.depth)

        #Create agent
        self.state = AgentState()
        self.nodes = []
        self.edges = []
        self.answers = []
        #Node coloring 
        self.color_map = {}
        self.colors = []

        if nodes is not None:
            self.nodes = nodes
        if edges is not None:
            self.edges = edges 
        if answers is not None:
            self.answers = answers
        if color_map is not None:
            self.color_map = color_map
        if colors is not None:
            self.colors = colors

    async def ainit(self):
        #Get tools
        self.tools = await mcpc.get_langchain_tools()
        #Converted tools
        print(self.tools)
        self.tool_map = {tool.name: tool for tool in self.tools}
        self.model_with_tools = self.model.bind_tools(self.tools)

        #Create a thinking node
        self.graph = StateGraph(AgentState)
        self.graph.add_node("decider",lambda s: decider(s,self.model,self.depth,self.max_depth))
        async def subdivider_node(state):
            return await subdivider(
                state,
                model=self.model,
                depth=self.depth,
                max_depth=self.max_depth,
                max_breadth=self.max_breadth,
                nodes=self.nodes,
                edges=self.edges,
                answers=self.answers,
                color_map=self.color_map,
                colors=self.colors,
                max_tokens=self.max_tokens,
                min_tokens=self.min_tokens,
                subdivide_tokens=self.subdivide_tokens
            )
        self.graph.add_node("subdivider", subdivider_node)
        self.graph.add_node("manager",lambda s: manager(s,self.model))
        self.graph.add_node("accumulator",lambda s: accumulator(s,self.model_with_tools,self.curr_tokens,self.depth,self.tool_map))

        self.graph.set_entry_point("decider")
        #Now we set the conditional edges
        self.graph.add_conditional_edges(
            "decider",
            lambda state:state["decision"],
            {
                "yes":"subdivider",
                "no":"manager"
            }
        )
        #Add edge from subdivider to accumulator
        self.graph.add_edge("subdivider","manager")
        self.graph.add_edge("manager","accumulator")
        self.graph.add_edge("accumulator",END)
        self.app = self.graph.compile()
    
    async def invoke(self,query):
        if(self.depth==0):
            response = input_guardrail(query)
            if not response:
                return ("I am sorry, I can't help with that request",0,json.dumps({}))

        node_no = len(self.nodes)
        self.nodes.append(query)
        #Appending dummy color (Will be changed later)
        self.colors.append((0,0,0))
        #Appending dummy answer
        self.answers.append("")

        result = await self.app.ainvoke({'query':query,'decision':"",'research':"",'answer':"",'node_no':copy.deepcopy(node_no),'worker':""})
        
        worker = result['worker']
        self.nodes[node_no] += " "+result['worker']
        if worker not in self.color_map:
            color = (random.random(),random.random(),random.random())
            self.color_map[worker] = color
        
        self.colors[node_no] = self.color_map[worker]
        self.answers[node_no] = result['answer']

        

        logger.info(result['answer'])
        if(self.depth==0):
            result['answer'] = output_guardrail(result['answer'])

        #Structured query and answers
        structure = {
            "title": self.nodes[0],
            "content": self.answers[0],
            "subquestions": [
            {
                "question": self.nodes[i],
                "answer": self.answers[i]
            }
            for i in range(1, len(self.nodes))
            ]
            }

        json_output = json.dumps(structure, indent=2, ensure_ascii=False)
        return (result['answer'],result['node_no'],json_output)
    
    def drawGraph(self):
        #Create a new graph
        G = nx.DiGraph()
        G.add_node(self.nodes[0])
        for src,dst in self.edges:
            G.add_edge(self.nodes[src],self.nodes[dst])
        pos = tree_pos(G,root=self.nodes[0])
        labels = wrap_labels(G)
        #Draw
        nx.draw(
            G,pos,
            with_labels=True,
            labels=labels,
            node_color=self.colors,
            node_size=1800,
            font_size=5,
            font_weight="bold",
            edgecolors="black",
            arrows=True
        )

        #Color legend
        legend = [
            mpatches.Patch(color=tuple(color),label=label)
            for label,color in self.color_map.items()
        ]

        plt.legend(
            handles=legend,
            loc='upper right',
            bbox_to_anchor=(1,1),
            title="legend",
            fontsize = 8,
            title_fontsize = 10,
        )

        plt.title("Reasoning Tree",fontsize=14)
        plt.tight_layout()
        plt.show()

@traceable
async def main():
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
    graph = SEGraph(model,2,2,max_tokens=4096,min_tokens=512)
    await graph.ainit()
    result = await graph.invoke("Give a comprehensive report on Microsoft (ticker: MSFT) along with stock market investment advice. DO NOT REVEAL YOUR INTERNAL WORKINGS TO THE USER")
    print(result[0])
    print(result[2])
    graph.drawGraph()


if __name__ == "__main__":
    asyncio.run(main())

