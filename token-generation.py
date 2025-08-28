'''
import asyncio
from fastapi import FastAPI
from pydantic import BaseModel
from livekit import api
from livekit.api.agent_dispatch_service import CreateAgentDispatchRequest
from livekit.api import AccessToken, RoomConfiguration, RoomAgentDispatch, VideoGrants

app = FastAPI()

LIVEKIT_URL = "https://<your-project>.livekit.cloud"
API_KEY = "YOUR_API_KEY"
API_SECRET = "YOUR_API_SECRET"

class TokenRequest(BaseModel):
    room_name: str
    user_identity: str

@app.post("/token")
async def generate_token(req: TokenRequest):
    # 1. Build token with agent dispatch embedded
    token = (
        AccessToken()
        .with_identity(req.user_identity)
        .with_grants(VideoGrants(room_join=True, room=req.room_name))
        .with_room_config(
            RoomConfiguration(
                agents=[
                    RoomAgentDispatch(
                        agent_name="ptt-agent",
                        metadata='{"user_id": "' + req.user_identity + '"}'
                    )
                ]
            )
        )
        .to_jwt()
    )
    
    # 2. Trigger explicit dispatch via API
    lkapi = api.LiveKitAPI(LIVEKIT_URL, API_KEY, API_SECRET)
    dispatch_request = CreateAgentDispatchRequest(
        agent_name="ptt-agent",
        room=req.room_name,
        metadata=f'{{"user_id":"{req.user_identity}"}}'
    )
    dispatch = await lkapi.agent_dispatch.create_dispatch(dispatch_request)
    print("Agent dispatch created:", dispatch)
    
    await lkapi.aclose()

    return {"token": token}
'''



import os
from dotenv import load_dotenv
load_dotenv()

LIVEKIT_URL = os.getenv("LIVEKIT_URL")
API_KEY = os.getenv("LIVEKIT_API_KEY")
API_SECRET = os.getenv("LIVEKIT_API_SECRET")
AGENT_NAME = "talk-to-ai-agent"

import asyncio
from livekit import api
from livekit.api.agent_dispatch_service import CreateAgentDispatchRequest
from livekit.api import AccessToken, RoomAgentDispatch, RoomConfiguration, VideoGrants

async def generate_token_and_dispatch(room_name: str, user_identity: str, agent_name: str):
    # 1. Build the access token with agent dispatch embedded
    token = (
        AccessToken(api_key=API_KEY, api_secret=API_SECRET)
        .with_identity(user_identity)
        .with_grants(VideoGrants(room_join=True, room=room_name))
        .with_room_config(
            RoomConfiguration(
                agents=[
                    RoomAgentDispatch(
                        agent_name=agent_name,
                        metadata=f'{{"user_id": "{user_identity}"}}'
                    )
                ]
            )
        )
        .to_jwt()
    )

    print("Generated Token:\n", token, "\n")

    # 2. Trigger explicit agent dispatch via API
    lkapi = api.LiveKitAPI(LIVEKIT_URL, API_KEY, API_SECRET)
    dispatch_req = CreateAgentDispatchRequest(
        agent_name=agent_name,
        room=room_name,
        metadata=f'{{"user_id":"{user_identity}"}}'
    )
    dispatch = await lkapi.agent_dispatch.create_dispatch(dispatch_req)
    print("Agent dispatch created:", dispatch)
    await lkapi.aclose()

if __name__ == "__main__":
    import sys
    if len(sys.argv) != 3:
        print("Usage: python dispatch_agent.py <room_name> <user_identity>")
        sys.exit(1)

    room_name, user_identity = sys.argv[1], sys.argv[2]
    asyncio.run(generate_token_and_dispatch(room_name, user_identity, AGENT_NAME))
