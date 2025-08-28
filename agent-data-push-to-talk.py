import os
import time
import json
import logging
import asyncio
from collections.abc import AsyncIterable

import time
from datetime import datetime
from dotenv import load_dotenv

from livekit import api

from livekit import rtc
from livekit.agents import Agent, AgentSession, JobContext, JobRequest, RoomIO, \
    WorkerOptions, cli, ConversationItemAddedEvent, CloseEvent, metrics, MetricsCollectedEvent
from livekit.agents.llm import ChatContext, ChatMessage, StopResponse
from livekit.plugins import deepgram, openai, speechify, silero
from livekit.agents.voice.room_io import RoomInputOptions
#from livekit.agents.voice.transcription.filters import filter_markdown
from livekit.plugins import noise_cancellation

from livekit.agents import UserStateChangedEvent, AgentStateChangedEvent
from livekit.agents.metrics import LLMMetrics, STTMetrics, TTSMetrics, EOUMetrics

logger = logging.getLogger("push-to-talk")
logger.setLevel(logging.INFO)

load_dotenv()

# Configure logging
logger = logging.getLogger("push-to-talk-agent")
logger.setLevel(logging.INFO)

console = logging.StreamHandler()
console.setLevel(logging.INFO)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
console.setFormatter(formatter)
logger.addHandler(console)

load_dotenv()



class MyAgent(Agent):
    def __init__(self) -> None:
        stt = deepgram.STT(model="nova-3", language="en-US", smart_format=True, profanity_filter=True, numerals=True)
        llm = openai.LLM(model="gpt-4o-mini")
        tts = speechify.TTS(model="simba-english", voice_id="jack", text_normalization=True, loudness_normalization=True)

        super().__init__(
            instructions="You are a helpful assistant.",
            stt=stt,
            llm=llm,
            tts=tts,
        )

        def llm_metrics_wrapper(metrics: LLMMetrics):
            asyncio.create_task(self.on_llm_metrics_collected(metrics))
        llm.on("metrics_collected", llm_metrics_wrapper)

        def stt_metrics_wrapper(metrics: STTMetrics):
            asyncio.create_task(self.on_stt_metrics_collected(metrics))
        stt.on("metrics_collected", stt_metrics_wrapper)


        '''def eou_metrics_wrapper(metrics: EOUMetrics):
            asyncio.create_task(self.on_eou_metrics_collected(metrics))
        stt.on("eou_metrics_collected", eou_metrics_wrapper)'''

        def tts_metrics_wrapper(metrics: TTSMetrics):
            asyncio.create_task(self.on_tts_metrics_collected(metrics))
        tts.on("metrics_collected", tts_metrics_wrapper)
        
        
        # Room context will be set when the agent starts
        self.room_context = None
        # Session reference will be set when the agent starts
        self._agent_session = None
    
    def set_room_context(self, ctx: JobContext):
        """Set the room context for the agent to use for publishing data"""
        self.room_context = ctx
        logger.info("Room context set for agent")

    def set_session(self, session: AgentSession):
        """Set the session reference for the agent to use during cleanup"""
        self._agent_session = session
        logger.info("Session reference set for agent")
            

    async def on_user_turn_completed(self, turn_ctx: ChatContext, new_message: ChatMessage) -> None:
        # callback before generating a reply after user turn committed

        #logger.info(f"💬 User input >>>>>>>>>>{new_message.content}")
        if not new_message.text_content:
            # for example, raise StopResponse to stop the agent from generating a reply
            logger.info("ignore empty user turn")
            raise StopResponse()

        payload = json.dumps({
                "type": "user_input", 
                "text": new_message.text_content,
                "timestamp": None
            }).encode("utf-8")


        await self.room_context.room.local_participant.publish_data(
                    payload, 
                    reliable=True
                )


    async def llm_node(self, chat_ctx, tools, model_settings):
        # Insert custom preprocessing here
        final_text = ""
        usage = None

        async for chunk in Agent.default.llm_node(self, chat_ctx, tools, model_settings):
            # Insert custom postprocessing here
            # Collect text if present
            if chunk.delta and chunk.delta.content:
                final_text += chunk.delta.content

            # Capture usage when it arrives (usually in the final chunk)
            if chunk.usage:
                usage = chunk.usage
            yield chunk

        #print("✅ LLM OUTPUT >>>>>>>>>> Final Text:", final_text)
        #print("📊 LLM OUTPUT >>>>>>>>>> Usage:", usage)

        payload = json.dumps({
                "type": "agent_output", 
                "text": final_text,
                "timestamp": None
            }).encode("utf-8")


        await self.room_context.room.local_participant.publish_data(
                    payload, 
                    reliable=True
                )

    async def on_enter(self):
        #logger.info("on_enter >>>>>>>>>>")
        #logger.info(f"Room context in on_enter: {self.room_context}")
        #if self.room_context:
        #    logger.info(f"Room context attributes: {dir(self.room_context)}")
        #    if hasattr(self.room_context, 'room'):
        #        logger.info(f"Room object: {self.room_context.room}")
        #        logger.info(f"Room attributes: {dir(self.room_context.room)}")
        
        # Say the greeting
        await self._agent_session.say("Hello! I'm here to talk to you. What would you like to talk about?")

        
        # Send initial greeting to client via data channel
        try:
            payload = json.dumps({
                "type": "agent_speaking_start", 
                "text": "Hello! I'm here to talk to you. What would you like to talk about?",
                "timestamp": None
            }).encode("utf-8")
            
            logger.info(f"Attempting to publish agent_speaking_start with payload: {payload}")
            
            # Use the room context to publish data
            if self.room_context and hasattr(self.room_context, 'room'):
                logger.info("✅ Room context and room available, publishing data...")
                
                # Publish with topic``
                await self.room_context.room.local_participant.publish_data(
                    payload, 
                    reliable=True
                )
                logger.info("✅ Successfully published agent_speaking_start to client")
                
                # Also publish without topic to ensure it's received
                
            else:
                logger.warning("❌ Cannot publish agent_speaking_start: room context not available")
                if self.room_context:
                    logger.warning(f"Room context type: {type(self.room_context)}")
                    logger.warning(f"Room context attributes: {dir(self.room_context)}")
        except Exception as e:
            logger.error(f"❌ Error publishing agent_speaking_start: {e}")
            import traceback
            logger.error(f"Traceback: {traceback.format_exc()}")
        
        
        # Send speaking done notification
        try:
            payload = json.dumps({
                "type": "agent_speaking_done", 
                "timestamp": None
            }).encode("utf-8")
            
            logger.info(f"Attempting to publish agent_speaking_done with payload: {payload}")
            
            if self.room_context and hasattr(self.room_context, 'room'):
                logger.info("✅ Room context and room available, publishing data...")
                
                # Publish with topic
                await self.room_context.room.local_participant.publish_data(
                    payload, 
                    topic="agent_state",
                    reliable=True
                )
                logger.info("✅ Successfully published agent_speaking_done to client")
                

            else:
                logger.warning("❌ Cannot publish agent_speaking_done: room context not available")
        except Exception as e:
            logger.error(f"❌ Error publishing agent_speaking_done: {e}")
            import traceback
            logger.error(f"Traceback: {traceback.format_exc()}")


    async def on_llm_metrics_collected(self, metrics: LLMMetrics) -> None:
        print("\n--- LLM Metrics ---")
        print(f"Prompt Tokens: {metrics.prompt_tokens}")
        print(f"Completion Tokens: {metrics.completion_tokens}")
        print(f"Tokens per second: {metrics.tokens_per_second:.4f}")
        print(f"Time taken : {metrics.duration}")
        print(f"Speed : Token / second : {metrics.tokens_per_second:.4f}")
        print(f"TTFT: {metrics.ttft:.4f}s")
        print("------------------\n")

    async def on_exit(self):
        """Clean up transcription forwarders when agent exits"""
        logger.info("on_exit >>>>>>>>>>")

        '''
        payload = json.dumps({
                "type": "agent_exit", 
                "timestamp": None
            }).encode("utf-8")

        await self.room_context.room.local_participant.publish_data(
                    payload, 
                    reliable=True
                )'''
        
    async def on_stt_metrics_collected(self, metrics: STTMetrics) -> None:
        print("\n--- STT Metrics ---")
        print(f"Duration: {metrics.duration:.4f}s")
        print(f"Audio Duration: {metrics.audio_duration:.4f}s")
        print(f"Streamed: {'Yes' if metrics.streamed else 'No'}")
        print("------------------\n")

    async def on_tts_metrics_collected(self, metrics: TTSMetrics) -> None:
        print("\n--- TTS Metrics ---")
        print(f"TTFB: {metrics.ttfb:.4f}s")
        print(f"Duration: {metrics.duration:.4f}s")
        print(f"Audio Duration: {metrics.audio_duration:.4f}s")
        print(f"Streamed: {'Yes' if metrics.streamed else 'No'}")
        print(f"Character count : {metrics.characters_count:.4f}")
        print("------------------\n")



async def entrypoint(ctx: JobContext):
        usage_collector = metrics.UsageCollector()

        #try:

        #disconnect user after 20 seconds of inactivity
        session = AgentSession(turn_detection="manual", user_away_timeout=10, vad=silero.VAD.load(),)
        room_io = RoomIO(session, room=ctx.room)
        
        await room_io.start()

        agent = MyAgent()
        
        # Set the room context on the agent so it can publish data
        agent.set_room_context(ctx)
        agent.set_session(session) # Set the session reference
        
        logger.info("Starting session with agent...")
        await session.start(agent=agent, room=ctx.room, room_input_options=RoomInputOptions(
                noise_cancellation=noise_cancellation.BVC(),
            ),)
        logger.info("Session started successfully")
        
        # disable input audio at the start
        session.input.set_audio_enabled(False)


        @session.on("user_state_changed")
        def on_user_state_changed(ev: UserStateChangedEvent):
            event_type = ""
            if ev.new_state == "speaking":
                print("User started speaking")
                event_type = "user_speaking"
            elif ev.new_state == "listening":
                print("User stopped speaking")
                event_type = "user_listening"
            elif ev.new_state == "away":
                print("User is not present (e.g. disconnected) ", time.time())
                event_type = "user_away"

            if event_type and event_type != "user_away":
                payload = json.dumps({
                    "type": event_type, 
                    "timestamp": None
                }).encode("utf-8")
                
                asyncio.create_task(ctx.room.local_participant.publish_data(
                    payload, 
                    reliable=True
                ))
            elif event_type == "user_away":
                logger.info("User away, shutting down gracefully...")

                api_client = api.LiveKitAPI(
                        url=os.getenv("LIVEKIT_URL"),
                        api_key=os.getenv("LIVEKIT_API_KEY"),
                        api_secret=os.getenv("LIVEKIT_API_SECRET")
                )

                # Request server to delete the room
                asyncio.create_task(api_client.room.delete_room(api.DeleteRoomRequest(room=ctx.job.room.name)))

                # Optionally, clean up client resources
                asyncio.create_task(api_client.aclose())
                #call server to server api for it
                ctx.shutdown(reason="User away")    

            
                

        @session.on("agent_state_changed")
        def on_agent_state_changed(ev: AgentStateChangedEvent):
            event_type = ""
            if ev.new_state == "initializing":
                print("Agent is starting up")
                event_type = "agent_initializing"
            elif ev.new_state == "idle":
                print("Agent is ready but not processing")
                event_type = "agent_idle"
            elif ev.new_state == "listening":
                print("Agent is listening for user input")
                event_type = "agent_listening"
            elif ev.new_state == "thinking":
                print("Agent is processing user input and generating a response")
                event_type = "agent_thinking"
            elif ev.new_state == "speaking":
                print("Agent started speaking")
                event_type = "agent_speaking"

            if event_type:
                payload = json.dumps({
                    "type": event_type, 
                    "timestamp": None
                }).encode("utf-8")


                asyncio.create_task(ctx.room.local_participant.publish_data(
                    payload, 
                    reliable=True
                ))

        # Add direct transcript listener to session for debugging
        #logger.info("Setting up transcript listener on session...")
        # Note: We're now using transcription forwarders instead of these direct listeners

        @ctx.room.local_participant.register_rpc_method("start_turn")
        async def start_turn(data: rtc.RpcInvocationData):

            event_type = "start_turn"
            payload = json.dumps({
                    "type": event_type, 
                    "timestamp": None
                }).encode("utf-8")

            await ctx.room.local_participant.publish_data(
                payload, 
                reliable=True
            )

            #logger.info("start_turn >>>>>>>>>>")
            #logger.info(f"start_turn data: {data}")
            #logger.info(f"start_turn caller_identity: {data.caller_identity}")
            
            session.interrupt()
            session.clear_user_turn()

            # listen to the caller if multi-user
            room_io.set_participant(data.caller_identity)
            session.input.set_audio_enabled(True)
            #logger.info("Audio input enabled for user turn")

        @session.on("conversation_item_added")
        def on_conversation_item_added(event: ConversationItemAddedEvent):
                print(
                    f"BINGO >>>>>>>>>> Conversation item added from {event.item.role}: {event.item.text_content}. interrupted: {event.item.interrupted}"
                )

        @ctx.room.local_participant.register_rpc_method("end_turn")
        async def end_turn(data: rtc.RpcInvocationData):
            #logger.info("end_turn >>>>>>>>>>")
            #logger.info(f"end_turn data: {data}")
            #logger.info(f"end_turn caller_identity: {data.caller_identity}")

            event_type = "end_turn"
            payload = json.dumps({
                    "type": event_type, 
                    "timestamp": None
                }).encode("utf-8")

            await ctx.room.local_participant.publish_data(
                payload, 
                reliable=True
            )
            
            session.input.set_audio_enabled(False)
            #logger.info("Audio input disabled, committing user turn...")
            
            session.commit_user_turn(
                # the timeout for the final transcript to be received after committing the user turn
                # increase this value if the STT is slow to respond
                transcript_timeout=10.0,
            )
            #logger.info("User turn committed, waiting for transcript...")

        @ctx.room.local_participant.register_rpc_method("cancel_turn")
        async def cancel_turn(data: rtc.RpcInvocationData):
            #logger.info("cancel_turn >>>>>>>>>>")
            event_type = "cancel_turn"
            payload = json.dumps({
                    "type": event_type, 
                    "timestamp": None
                }).encode("utf-8")

            await ctx.room.local_participant.publish_data(
                payload, 
                reliable=True
            )

            session.input.set_audio_enabled(False)
            session.clear_user_turn()
            logger.info("cancel turn")



        @session.on("metrics_collected")
        def _on_metrics_collected(ev: MetricsCollectedEvent):
            usage_collector.collect(ev.metrics)

        async def log_usage():
            #maybe call server to server api for it
            logger.info(">>>>>>>>>>>Logging usage...")
            summary = usage_collector.get_summary()

            event_type = "final_usage"
            data = {
                "llm_prompt_tokens": summary.llm_prompt_tokens,
                "llm_prompt_cached_tokens": summary.llm_prompt_cached_tokens,
                "llm_input_audio_tokens": summary.llm_input_audio_tokens,
                "llm_completion_tokens": summary.llm_completion_tokens,
                "llm_output_audio_tokens": summary.llm_output_audio_tokens,
                "tts_characters_count": summary.tts_characters_count,
                "tts_audio_duration": round(summary.tts_audio_duration, 2),
                "stt_audio_duration": round(summary.stt_audio_duration, 2),
                "end_time": time.time(),
            }
            payload = json.dumps({
                    "type": event_type,
                    "data": data,
                    "timestamp": None
                }).encode("utf-8")

            await ctx.room.local_participant.publish_data(
                payload, 
                reliable=True
            )

        @session.on("close")
        def on_close(ev: CloseEvent):
            logger.info("Session closed")
            #asyncio.create_task(log_usage())
            #call server to server api for it
            api_client = api.LiveKitAPI(
                        url=os.getenv("LIVEKIT_URL"),
                        api_key=os.getenv("LIVEKIT_API_KEY"),
                        api_secret=os.getenv("LIVEKIT_API_SECRET")
                )

            # Request server to delete the room
            asyncio.create_task(api_client.room.delete_room(api.DeleteRoomRequest(room=ctx.job.room.name)))

            # Optionally, clean up client resources
            asyncio.create_task(api_client.aclose())
            ctx.shutdown(reason="Session closed")

        async def my_shutdown_hook():
            logger.info(">>>>> I AM HERE Shutting down gracefully...")
            #maybe call server to server api for it
            api_client = api.LiveKitAPI(
                        url=os.getenv("LIVEKIT_URL"),
                        api_key=os.getenv("LIVEKIT_API_KEY"),
                        api_secret=os.getenv("LIVEKIT_API_SECRET")
                )

            # Request server to delete the room
            asyncio.create_task(api_client.room.delete_room(api.DeleteRoomRequest(room=ctx.job.room.name)))

            # Optionally, clean up client resources
            asyncio.create_task(api_client.aclose())
            ctx.shutdown(reason="Session complete")
            logger.info("Shutting down gracefully...")

        ctx.add_shutdown_callback(my_shutdown_hook)


async def handle_request(request: JobRequest) -> None:
    await request.accept(
        identity="ptt-agent",
        # this attribute communicates to frontend that we support PTT
        attributes={"push-to-talk": "1"},
    )


if __name__ == "__main__":

    opts = WorkerOptions(
        agent_name="talk-to-ai-agent",
        entrypoint_fnc=entrypoint,
        request_fnc=handle_request,
        drain_timeout=2.0,  # Reduced from 5.0 to 2.0 seconds
        shutdown_process_timeout=10,
    )

    try:
        cli.run_app(opts)
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt, shutting down gracefully...")
        # Force cleanup and exit
        os._exit(0)
    except Exception as e:
        logger.error(f"Agent worker failed unexpectedly: {e}", exc_info=True)
        os._exit(1)
    finally:
        logger.info("Agent worker shut down (either gracefully or via exception).")
