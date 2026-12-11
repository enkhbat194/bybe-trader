#  Drakkar-Software OctoBot-Tentacles
#  Copyright (c) Drakkar-Software, All rights reserved.
#
#  This library is free software; you can redistribute it and/or
#  modify it under the terms of the GNU Lesser General Public
#  License as published by the Free Software Foundation; either
#  version 3.0 of the License, or (at your option) any later version.
#
#  This library is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
#  Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public
#  License along with this library.

"""
Simple AI Evaluator Agent Team.
Orchestrates TA, Sentiment, and RealTime agents feeding into a Summarization agent.

DAG Structure:
    TechnicalAnalysis ──┐
    SentimentAnalysis ──┼──> Summarization
    RealTimeAnalysis ───┘
"""
import typing
import math
import octobot_evaluators.enums as evaluator_enums

import octobot_commons.constants as common_constants

import octobot_agents.team.channels.agents_team as agents_team
import octobot_agents.team.channels.ai_agents_team as ai_agents_team
import octobot_agents.agent.channels.ai_agent as ai_agent_channels

from tentacles.Agent.sub_agents.technical_analysis_agent import (
    TechnicalAnalysisAIAgentChannel,
    TechnicalAnalysisAIAgentProducer,
)
from tentacles.Agent.sub_agents.sentiment_analysis_agent import (
    SentimentAnalysisAIAgentChannel,
    SentimentAnalysisAIAgentProducer,
)
from tentacles.Agent.sub_agents.real_time_analysis_agent import (
    RealTimeAnalysisAIAgentChannel,
    RealTimeAnalysisAIAgentProducer,
)
from tentacles.Agent.sub_agents.summarization_agent import (
    SummarizationAIAgentChannel,
    SummarizationAIAgentProducer,
)
from tentacles.Agent.sub_agents.default_critic_agent import DefaultAICriticAgentProducer
from tentacles.Agent.teams.default_manager_agent import AIPlanTeamManagerAgentProducer
from tentacles.Agent.sub_agents.default_memory_agent import DefaultAIMemoryAgentProducer


class SimpleAIEvaluatorAgentsTeamChannel(agents_team.AbstractAgentsTeamChannel):
    pass


class SimpleAIEvaluatorAgentsTeamConsumer(agents_team.AbstractAgentsTeamChannelConsumer):
    pass


class SimpleAIEvaluatorAgentsTeam(ai_agents_team.AbstractSyncAgentsTeamChannelProducer):
    """
    Sync team that orchestrates evaluator agents.
    
    Execution flow:
    1. TechnicalAnalysis, SentimentAnalysis, RealTimeAnalysis run in parallel
    2. Their outputs feed into Summarization
    3. Summarization produces final eval_note and description
    
    Usage:
        team = SimpleAIEvaluatorAgentsTeam(ai_service=llm_service)
        results = await team.run(aggregated_data)
        # results["SummarizationAgent"] contains the final output
    """
    
    TEAM_NAME = "SimpleAIEvaluatorAgentsTeam"
    TEAM_CHANNEL = SimpleAIEvaluatorAgentsTeamChannel
    TEAM_CONSUMER = SimpleAIEvaluatorAgentsTeamConsumer
    
    CriticAgentClass = DefaultAICriticAgentProducer
    MemoryAgentClass = DefaultAIMemoryAgentProducer
    ManagerAgentClass = AIPlanTeamManagerAgentProducer
    
    def __init__(
        self,
        ai_service: typing.Any,
        model: str | None = None,
        max_tokens: int | None = None,
        temperature: float | None = None,
        channel: SimpleAIEvaluatorAgentsTeamChannel | None = None,
        team_id: str | None = None,
        include_ta: bool = True,
        include_sentiment: bool = True,
        include_realtime: bool = True,
    ):
        """
        Initialize the evaluator agent team.
        
        Args:
            ai_service: The LLM service instance.
            model: LLM model to use for all agents.
            max_tokens: Maximum tokens for LLM responses.
            temperature: Temperature for LLM randomness.
            channel: Optional output channel for team results.
            team_id: Unique identifier for this team instance.
            include_ta: Whether to include TechnicalAnalysis agent.
            include_sentiment: Whether to include SentimentAnalysis agent.
            include_realtime: Whether to include RealTimeAnalysis agent.
        """
        agents = []
        relations = []
        
        if include_ta:
            ta_producer = TechnicalAnalysisAIAgentProducer(
                channel=None,
                model=model,
                max_tokens=max_tokens,
                temperature=temperature,
            )
            agents.append(ta_producer)
            relations.append((TechnicalAnalysisAIAgentChannel, SummarizationAIAgentChannel))
        
        if include_sentiment:
            sentiment_producer = SentimentAnalysisAIAgentProducer(
                channel=None,
                model=model,
                max_tokens=max_tokens,
                temperature=temperature,
            )
            agents.append(sentiment_producer)
            relations.append((SentimentAnalysisAIAgentChannel, SummarizationAIAgentChannel))
        
        if include_realtime:
            realtime_producer = RealTimeAnalysisAIAgentProducer(
                channel=None,
                model=model,
                max_tokens=max_tokens,
                temperature=temperature,
            )
            agents.append(realtime_producer)
            relations.append((RealTimeAnalysisAIAgentChannel, SummarizationAIAgentChannel))
        
        # Always include summarization as the terminal agent
        summarization_producer = SummarizationAIAgentProducer(
            channel=None,
            model=model,
            max_tokens=max_tokens,
            temperature=temperature,
        )
        agents.append(summarization_producer)
        # Store reference for result lookup
        self.summarization_producer = summarization_producer
        
        super().__init__(
            channel=channel,
            agents=agents,
            relations=relations,
            ai_service=ai_service,
            team_name=self.TEAM_NAME,
            team_id=team_id,
            self_improving=False,
        )
    
    async def run_with_data(
        self,
        aggregated_data: dict,
        missing_data_types: list | None = None,
    ) -> tuple[float | str, str]:
        """
        Convenience method to run the team with aggregated evaluator data.
        
        Uses Deep Agent file system for context management between agents.
        Analysis results are saved to /analysis/* for cross-agent access.
        
        Args:
            aggregated_data: Dict mapping evaluator type to list of evaluations.
            missing_data_types: Optional list of missing evaluator types.
            
        Returns:
            Tuple of (eval_note, eval_note_description).
        """
        self.clear_transient_files()
        results = {}
        types = {
            TechnicalAnalysisAIAgentProducer: evaluator_enums.EvaluatorMatrixTypes.TA.value,
            SentimentAnalysisAIAgentProducer: evaluator_enums.EvaluatorMatrixTypes.SOCIAL.value,
            RealTimeAnalysisAIAgentProducer: evaluator_enums.EvaluatorMatrixTypes.REAL_TIME.value,
        }
        for producer in self.agents:
            if producer is self.summarization_producer:
                continue
            data_type = types.get(type(producer))
            if not data_type or not aggregated_data.get(data_type):
                return common_constants.START_PENDING_EVAL_NOTE, "Error: Missing required evaluator input"
            producer._bybe_tool_free = True
            if producer.memory_manager.is_enabled():
                return common_constants.START_PENDING_EVAL_NOTE, "Error: Memory tools not authorized in evaluator"
            result = await producer.execute(aggregated_data[data_type], self.ai_service)
            if not isinstance(result, dict):
                return common_constants.START_PENDING_EVAL_NOTE, "Error: Invalid evaluator output"
            try:
                value = float(result["eval_note"])
                description = result["eval_note_description"]
                confidence = float(result["confidence"])
                if (not math.isfinite(value) or not -1 <= value <= 1
                        or not math.isfinite(confidence) or not 0 < confidence <= 100
                        or not isinstance(description, str) or not description.strip()
                        or description.lower().startswith(("error", "no "))):
                    raise ValueError("Incomplete evaluator result")
            except (ValueError, TypeError, KeyError):
                return common_constants.START_PENDING_EVAL_NOTE, "Error: Required analysis stage failed"
            results[producer.name] = result
            self.save_analysis(producer.name.lower(), result)
        if not results:
            return common_constants.START_PENDING_EVAL_NOTE, "Error: No usable analysis"
        self.summarization_producer._bybe_tool_free = True
        return await self.summarization_producer.execute(results, self.ai_service, context_info={
            "missing_data_types": missing_data_types or [],
            "available_data_types": list(aggregated_data),
            "total_expected_types": list(aggregated_data) + (missing_data_types or []),
        })
