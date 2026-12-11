#  Drakkar-Software OctoBot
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

import typing
import time
import asyncio
import decimal
import copy
import octobot_trading.enums as trading_enums
from datetime import datetime

import octobot_commons.enums as commons_enums
import octobot_commons.constants as commons_constants
import octobot_evaluators.enums as evaluators_enums
from octobot_evaluators import matrix
from octobot_evaluators.matrix.channel.matrix import MatrixChannel
import octobot_evaluators.api as evaluators_api
import octobot_commons.evaluators_util as evaluators_util
import octobot_evaluators.constants as evaluators_constants
import octobot_trading.api as trading_api
import octobot_services.api.services as services_api
import octobot_agents.constants as agent_constants
import octobot_commons.constants as common_constants
import octobot_copy.enums as copy_enums

from tentacles.Trading.Mode.ai_trading_mode import ai_index_distribution, bybe_safety
from tentacles.Trading.Mode.index_trading_mode import index_trading
from tentacles.Agent.sub_agents.signal_agent import SignalAIAgentProducer
from tentacles.Agent.sub_agents.risk_agent import RiskAIAgentProducer
from tentacles.Agent.sub_agents.distribution_agent import DistributionAIAgentProducer

# Data keys
STRATEGY_DATA_KEY = "strategy_data"
CRYPTO_STRATEGY_DATA_KEY = "crypto_strategy_data"
GLOBAL_STRATEGY_DATA_KEY = "global_strategy_data"
AI_INSTRUCTIONS_KEY = "ai_instructions"


class AIIndexTradingModeProducer(index_trading.IndexTradingModeProducer):
    def __init__(self, channel, config, trading_mode, exchange_manager):
        super().__init__(channel, config, trading_mode, exchange_manager)
        self._global_strategy_data = {}
        self._crypto_strategy_data = {}  # {cryptocurrency: strategy_data}
        self.time_frame_filter = commons_constants.CONFIG_WILDCARD
        self._bybe_analysis_lock = asyncio.Lock()
        self._bybe_strategy_revision = 0

    def get_channels_registration(self):
        """
        Override parent to register on MATRIX_CHANNEL instead of candle channels.
        AI trading mode should only trade based on AI evaluator results (strategy evaluations),
        not on candle events directly.
        """
        return [
            self.TOPIC_TO_CHANNEL_NAME[commons_enums.ActivationTopics.EVALUATION_CYCLE.value]
        ]

    async def set_final_eval(
        self,
        matrix_id: str,
        cryptocurrency: typing.Optional[str],
        symbol: typing.Optional[str],
        time_frame,
        trigger_source: str,
    ) -> None:
        try:
            global_data = copy.deepcopy(self._collect_global_strategy_data(matrix_id))
            crypto_data = copy.deepcopy(self._collect_crypto_strategy_data(matrix_id))
        except BaseException:
            self._bybe_strategy_revision += 1
            self.trading_mode._bybe_permit = None
            self._global_strategy_data = {}
            self._crypto_strategy_data = {}
            raise
        if (global_data != self._global_strategy_data or crypto_data != self._crypto_strategy_data
                or not global_data or not crypto_data):
            self._bybe_strategy_revision += 1
            self.trading_mode._bybe_permit = None
        self._global_strategy_data = global_data
        self._crypto_strategy_data = crypto_data
        if self._global_strategy_data and self._crypto_strategy_data:
            await self._trigger_crypto_analysis(cryptocurrency, symbol, time_frame)

    def _collect_global_strategy_data(self, matrix_id: str) -> dict:
        strategy_data = {}
        strategy_type = evaluators_enums.EvaluatorMatrixTypes.STRATEGIES.value
        tentacle_nodes = matrix.get_tentacle_nodes(
            matrix_id=matrix_id,
            exchange_name=self.exchange_name,
            tentacle_type=strategy_type,
        )
        # Get global strategy nodes (cryptocurrency=None)
        for evaluated_strategy_node in matrix.get_tentacles_value_nodes(
            matrix_id,
            tentacle_nodes,
            cryptocurrency=None,
            symbol=None,
            time_frame=None,
        ):
            eval_note = evaluators_api.get_value(evaluated_strategy_node)
            note_description = evaluators_api.get_description(evaluated_strategy_node)
            source_time = evaluators_api.get_time(evaluated_strategy_node)
            if not bybe_safety.valid_evaluation(eval_note, note_description,
                    source_time,
                    self.exchange_manager.exchange.get_exchange_current_time(), 36 * 3600):
                continue
            is_valid = evaluators_util.check_valid_eval_note(
                eval_note,
                evaluators_api.get_type(evaluated_strategy_node),
                evaluators_constants.EVALUATOR_EVAL_DEFAULT_TYPE,
            )
            if not is_valid and not (
                eval_note == common_constants.START_PENDING_EVAL_NOTE
                and note_description == agent_constants.DEFAULT_AGENT_RESULT
            ):
                continue
            note_metadata = evaluators_api.get_metadata(evaluated_strategy_node)

            if strategy_type not in strategy_data:
                strategy_data[strategy_type] = []

            strategy_data[strategy_type].append(
                {
                    "eval_note": eval_note,
                    "description": note_description,
                    "source_time": float(source_time),
                    "metadata": note_metadata,
                    MatrixChannel.CRYPTOCURRENCY_KEY: None,
                    MatrixChannel.SYMBOL_KEY: None,
                    "evaluation_type": "global",
                }
            )

        return strategy_data

    def _collect_crypto_strategy_data(
        self,
        matrix_id: str
    ) -> dict:
        strategy_data = {}
        strategy_type = evaluators_enums.EvaluatorMatrixTypes.STRATEGIES.value
        tentacle_nodes = matrix.get_tentacle_nodes(
            matrix_id=matrix_id,
            exchange_name=self.exchange_name,
            tentacle_type=strategy_type,
        )
        try:
            indexed_coins = list(self.trading_mode.indexed_coins)
        except Exception:
            indexed_coins = []

        for cryptocurrency in indexed_coins:
            try:
                symbols = matrix.get_available_symbols(
                    matrix_id,
                    self.exchange_name,
                    strategy_type,
                    cryptocurrency,
                )
            except Exception:
                symbols = []
            if not symbols:
                symbols = [None]

            for symbol in symbols:
                try:
                    if symbol is None:
                        time_frames = [None]
                    else:
                        time_frames = matrix.get_available_time_frames(
                            matrix_id,
                            self.exchange_name,
                            strategy_type,
                            cryptocurrency,
                            symbol,
                        )
                except Exception:
                    time_frames = []
                if not time_frames:
                    time_frames = [None]

                for time_frame in time_frames:
                    for evaluated_strategy_node in matrix.get_tentacles_value_nodes(
                        matrix_id,
                        tentacle_nodes,
                        cryptocurrency=cryptocurrency,
                        symbol=symbol,
                        time_frame=time_frame,
                    ):
                        eval_note = evaluators_api.get_value(evaluated_strategy_node)
                        note_description = evaluators_api.get_description(evaluated_strategy_node)
                        source_time = evaluators_api.get_time(evaluated_strategy_node)
                        if not bybe_safety.valid_evaluation(eval_note, note_description,
                                source_time,
                                self.exchange_manager.exchange.get_exchange_current_time(), 2 * 3600):
                            continue
                        is_valid = evaluators_util.check_valid_eval_note(
                            eval_note,
                            evaluators_api.get_type(evaluated_strategy_node),
                            evaluators_constants.EVALUATOR_EVAL_DEFAULT_TYPE,
                        )
                        if not is_valid and not (
                            eval_note == common_constants.START_PENDING_EVAL_NOTE
                            and note_description == agent_constants.DEFAULT_AGENT_RESULT
                        ):
                            continue
                        note_metadata = evaluators_api.get_metadata(evaluated_strategy_node)

                        if cryptocurrency not in strategy_data:
                            strategy_data[cryptocurrency] = {strategy_type: []}
                        elif strategy_type not in strategy_data[cryptocurrency]:
                            strategy_data[cryptocurrency][strategy_type] = []

                        strategy_data[cryptocurrency][strategy_type].append(
                            {
                                "eval_note": eval_note,
                                "description": note_description,
                                "source_time": float(source_time),
                                "metadata": note_metadata,
                                MatrixChannel.CRYPTOCURRENCY_KEY: cryptocurrency,
                                MatrixChannel.SYMBOL_KEY: symbol,
                                MatrixChannel.TIME_FRAME_KEY: time_frame,
                                "evaluation_type": "crypto_specific",
                            }
                        )

        return strategy_data

    def _has_filtered_global_strategy_data(self) -> bool:
        strategy_type = evaluators_enums.EvaluatorMatrixTypes.STRATEGIES.value
        try:
            entries = self._global_strategy_data.get(strategy_type, [])
        except Exception:
            return False
        for entry in entries:
            try:
                if entry.get(MatrixChannel.CRYPTOCURRENCY_KEY) is None:
                    return True
            except Exception:
                continue
        return False

    def _has_filtered_crypto_strategy_data(self, indexed_coins: list[str]) -> bool:
        strategy_type = evaluators_enums.EvaluatorMatrixTypes.STRATEGIES.value
        for coin in indexed_coins:
            try:
                strategy_data = self._crypto_strategy_data.get(coin, {})
                entries = strategy_data.get(strategy_type, [])
            except Exception:
                return False
            has_entries = False
            for entry in entries:
                try:
                    if entry.get(MatrixChannel.CRYPTOCURRENCY_KEY) is not None:
                        has_entries = True
                        break
                except Exception:
                    continue
            if not has_entries:
                return False
        return True

    def _collect_all_strategy_data(
        self, matrix_id: str, cryptocurrency: str, symbol: str, time_frame=None
    ) -> dict:
        """
        Legacy method: Collect all strategy data (both global and crypto-specific).
        Kept for backwards compatibility.
        """
        strategy_data = {}
        strategy_type = evaluators_enums.EvaluatorMatrixTypes.STRATEGIES.value
        tentacle_nodes = matrix.get_tentacle_nodes(
            matrix_id=matrix_id,
            exchange_name=self.exchange_name,
            tentacle_type=strategy_type,
        )
        for evaluated_strategy_node in matrix.get_tentacles_value_nodes(
            matrix_id,
            tentacle_nodes,
            cryptocurrency=cryptocurrency,
            symbol=symbol,
            time_frame=time_frame,
        ):
            eval_note = evaluators_api.get_value(evaluated_strategy_node)
            note_description = evaluators_api.get_description(evaluated_strategy_node)
            if not note_description:
                continue
            is_valid = evaluators_util.check_valid_eval_note(
                eval_note,
                evaluators_api.get_type(evaluated_strategy_node),
                evaluators_constants.EVALUATOR_EVAL_DEFAULT_TYPE,
            )
            if not is_valid and not (
                eval_note == common_constants.START_PENDING_EVAL_NOTE
                            and note_description == agent_constants.DEFAULT_AGENT_RESULT
            ):
                continue
            note_metadata = evaluators_api.get_metadata(evaluated_strategy_node)

            if strategy_type not in strategy_data:
                strategy_data[strategy_type] = []

            strategy_data[strategy_type].append(
                {
                    "eval_note": eval_note,
                    "description": note_description,
                    "metadata": note_metadata,
                    MatrixChannel.CRYPTOCURRENCY_KEY: cryptocurrency,
                    MatrixChannel.SYMBOL_KEY: symbol,
                }
            )

        return strategy_data

    async def _trigger_crypto_analysis(
        self,
        cryptocurrency: typing.Optional[str],
        symbol: typing.Optional[str],
        time_frame,
    ):       
        # TODO Check if all cryptocurrencies have been analyzed

        # Only run the full agent team when we have data for all tracked coins
        if not self.trading_mode.indexed_coins:
            self.logger.debug("No indexed coins configured, skipping agent analysis.")
            return
        
        # Check if we have crypto strategy data for all indexed coins (exclude reference market)
        reference_market = self.exchange_manager.exchange_personal_data.portfolio_manager.reference_market
        indexed_coins = [coin for coin in self.trading_mode.indexed_coins if coin != reference_market]

        if not self._has_filtered_global_strategy_data():
            self.logger.debug("Waiting for filtered global strategy data.")
            return

        if not self._has_filtered_crypto_strategy_data(indexed_coins):
            self.logger.debug(
                "Waiting for filtered crypto strategy data. Have: %s Need: %s",
                list(self._crypto_strategy_data.keys()),
                indexed_coins,
            )
            return
        
        # TODO check if all coins are ready        
        self.logger.debug("All strategy data collected. Running AI agents...")
        
        try:
            if self._bybe_analysis_lock.locked():
                return
            async with self._bybe_analysis_lock:
                await self._run_agents()
        except Exception as e:
            self.logger.exception(f"Error running AI agents: {e}")
    
    async def _run_agents(self):
        """
        Run AI agents using TradingAgentTeam to analyze portfolio and generate distribution decisions.
        
        The team orchestrates:
        1. Signal agent - analyzes all cryptocurrencies and synthesizes signals
        2. Risk agent - evaluates portfolio risk based on signals
        3. Distribution agent - makes final allocation decisions
        """        
        if not paper_spot_only(self.exchange_manager):
            self.logger.warning("BYBE validation phase: AI live orders blocked")
            return
        if self.trading_mode._bybe_permit is not None and time.monotonic() > self.trading_mode._bybe_permit["expires"]:
            self.trading_mode._bybe_permit = None
        if self.trading_mode.is_processing_rebalance or self.trading_mode._bybe_permit is not None:
            return
        if self.trading_mode.reference_market_ratio != decimal.Decimal(1):
            self.logger.warning("BYBE requires 100% allocation accounting during paper validation")
            return
        ai_service = await self._get_ai_service()
        if ai_service is None:
            self.logger.error("Failed to create AI service. Check AI configuration.")
            return
        
        # Build state
        started = time.monotonic()
        snapshot = self._holdings_snapshot()
        state = self._build_agent_state()
        revision = self._bybe_strategy_revision
        try:
            bybe_safety.strategy_freshness_budget(
                state["global_strategy_data"], state["crypto_strategy_data"],
                self.exchange_manager.exchange.get_exchange_current_time())
        except ValueError:
            return
        if state["orders"]["open_orders"]:
            self.logger.warning("BYBE skips analysis with open orders")
            return
        if not bybe_safety.same_holdings(snapshot, self._holdings_snapshot()):
            return
        
        if self.trading_mode.config.get(AIIndexTradingMode.USE_DEEP_AGENT_KEY, False):
            self.logger.warning("BYBE Deep Agent execution is not validated; skipping")
            return
        # Fixed, auditable stages replace the free-form manager/debate for this
        # paper validation branch. No background self-improvement or tool access.
        options = {
            "channel": None,
            "model": self.trading_mode.config.get(AIIndexTradingMode.MODEL_KEY),
            "max_tokens": self.trading_mode.config.get(AIIndexTradingMode.MAX_TOKENS_KEY),
            "temperature": self.trading_mode.config.get(AIIndexTradingMode.TEMPERATURE_KEY),
            "enable_memory": False,
        }
        signal_agent = SignalAIAgentProducer(**options)
        risk_agent = RiskAIAgentProducer(**options)
        allocation_agent = DistributionAIAgentProducer(**options)
        for producer in (signal_agent, risk_agent, allocation_agent):
            producer._bybe_tool_free = True
        try:
            distribution_output, risk_output = await bybe_safety.run_validated_pipeline(
                state, signal_agent, risk_agent, allocation_agent, ai_service)
        except Exception as err:
            self.logger.warning("BYBE pipeline rejected: %s", type(err).__name__)
            return

        if distribution_output is None:
            self.logger.warning("Agent team returned no distribution output.")
            return
        
        self.logger.info(
            f"TradingAgentTeam completed. Urgency: {distribution_output.rebalance_urgency}"
        )
        self.logger.info(f"AI Reasoning: {distribution_output.reasoning}")
        for dist in distribution_output.distributions:
            self.logger.info(
                f"  {dist.asset}: {dist.percentage:.1f}% ({dist.action}) - {dist.explanation}"
            )
        
        # AI percentages are absolute targets, not delta instructions.
        if distribution_output.rebalance_urgency == "none":
            return
        if time.monotonic() - started > bybe_safety.DECISION_TTL:
            self.logger.warning("BYBE discarded expired AI decision")
            return
        if not bybe_safety.same_holdings(snapshot, self._holdings_snapshot()):
            self.logger.warning("BYBE holdings changed during analysis")
            return
        if (revision != self._bybe_strategy_revision
                or state["global_strategy_data"] != self._global_strategy_data
                or state["crypto_strategy_data"] != self._crypto_strategy_data):
            self.logger.warning("BYBE discarded decision for changed strategy data")
            return
        try:
            allowed = set(state["cryptocurrencies"])
            allowed.add(state["reference_market"])
            if any(qty > 0 and asset not in allowed for asset, qty in state["portfolio"]["holdings"].items()):
                raise ValueError("Non-indexed holding prevents complete allocation")
            targets = bybe_safety.validate_targets(distribution_output.distributions, allowed, state["reference_market"])
            bybe_safety.enforce_risk(targets, risk_output, state["reference_market"])
            freshness_budget = bybe_safety.strategy_freshness_budget(
                state["global_strategy_data"], state["crypto_strategy_data"],
                self.exchange_manager.exchange.get_exchange_current_time())
        except (ValueError, TypeError, decimal.InvalidOperation) as err:
            self.logger.warning("BYBE rejected AI allocation: %s", err)
            return
        await self._submit_validated_targets(targets, snapshot, freshness_budget)

    def _build_agent_state(self) -> dict:
        """
        Build the state dictionary for agent execution.
        """
        portfolio_state = self._build_portfolio_state()
        orders_state = self._build_orders_state()
        current_distribution = bybe_safety.actual_weights(portfolio_state["holdings_value"])

        reference_market = self.exchange_manager.exchange_personal_data.portfolio_manager.reference_market
        traded_symbols = trading_api.get_trading_symbols(self.exchange_manager, include_additional_pairs=True)
        # Only configured spot pairs quoted in the reference currency may be targeted.
        cryptocurrencies = sorted({symbol.base for symbol in traded_symbols
                                    if symbol.quote == reference_market} & set(self.trading_mode.indexed_coins))
        if not cryptocurrencies:
            raise ValueError("No eligible indexed pairs")
        current_distribution = {asset: current_distribution.get(asset, 0.0)
                                for asset in set(cryptocurrencies) | {reference_market}}

        return {
            "global_strategy_data": copy.deepcopy(self._global_strategy_data),
            "crypto_strategy_data": copy.deepcopy(self._crypto_strategy_data),
            "cryptocurrencies": cryptocurrencies,
            "reference_market": reference_market,
            "portfolio": portfolio_state,
            "orders": orders_state,
            "current_distribution": current_distribution,
            "configured_target_distribution": self._build_current_distribution(),
            "signal_outputs": {"signals": {}},
            "risk_output": None,
            "signal_synthesis": None,
            "distribution_output": None,
            "exchange_name": self.exchange_name,
            "timestamp": datetime.utcnow().isoformat(),
        }
    
    def _build_portfolio_state(self) -> dict:
        """Build portfolio state from exchange manager."""
        portfolio = trading_api.get_portfolio(self.exchange_manager)
        reference_market = trading_api.get_portfolio_reference_market(self.exchange_manager)
        
        holdings = {}
        holdings_value = {}
        manager = self.exchange_manager.exchange_personal_data.portfolio_manager
        converter = manager.portfolio_value_holder.value_converter
        for asset, amount in portfolio.items():
            raw = amount.total if hasattr(amount, "total") else amount.get("total") if isinstance(amount, dict) else amount
            quantity = bybe_safety.decimal_value(raw)
            holdings[asset] = float(quantity)
            if quantity:
                value = converter.evaluate_value(asset, quantity, raise_error=True,
                                                  target_currency=reference_market, init_price_fetchers=False)
                converted = bybe_safety.decimal_value(value)
                if converted <= 0:
                    raise ValueError("Missing positive valuation for held asset")
                holdings_value[asset] = float(converted)
        total_value = sum(holdings_value.values())
        if total_value <= 0:
            raise ValueError("Missing verified portfolio valuation")
        available_balance = float(bybe_safety.decimal_value(
            manager.portfolio.get_currency_portfolio(reference_market).available))
        
        return {
            "holdings": holdings,
            "holdings_value": holdings_value,
            "total_value": total_value,
            "reference_market": reference_market,
            "available_balance": available_balance,
        }
    
    def _build_orders_state(self) -> dict:
        """Build orders state from exchange manager."""
        try:
            open_orders = trading_api.get_open_orders(self.exchange_manager)
            orders_list = [
                {
                    "symbol": order.symbol,
                    "side": order.side.value if hasattr(order.side, 'value') else str(order.side),
                    "type": order.order_type.value if hasattr(order.order_type, 'value') else str(order.order_type),
                    "amount": float(order.origin_quantity),
                    "price": float(order.origin_price) if order.origin_price else None,
                    "status": order.status.value if hasattr(order.status, 'value') else str(order.status),
                }
                for order in open_orders
            ]
        except Exception as err:
            raise ValueError("Could not verify open orders") from err
        
        return {
            "open_orders": orders_list,
            "pending_orders": [],
            "recent_trades": [],
        }
    
    def _build_current_distribution(self) -> dict:
        """Build current distribution from trading mode."""
        if not hasattr(self.trading_mode, 'ratio_per_asset') or not self.trading_mode.ratio_per_asset:
            return {}
        
        return {
            asset: float(data.get(copy_enums.DistributionKeys.VALUE, 0))
            for asset, data in self.trading_mode.ratio_per_asset.items()
        }
    
    async def _get_ai_service(self):
        ai_service = await services_api.get_ai_service(
            is_backtesting=self.exchange_manager.is_backtesting
        )
        if not ai_service:
            self.logger.error("AIService not available, cannot perform AI analysis")
            return None
        return ai_service
    
    def _holdings_snapshot(self):
        return portfolio_snapshot(self.exchange_manager)

    async def ensure_index(self):
        # Inherited manual/candle entry points may not rebalance without a fresh AI authorization.
        permit = self.trading_mode._bybe_permit
        if permit is None or time.monotonic() > permit["expires"]:
            self.trading_mode._bybe_permit = None
            return
        if not paper_spot_only(self.exchange_manager):
            self.trading_mode._bybe_permit = None
            return
        try:
            if not bybe_safety.same_holdings(permit["holdings"], self._holdings_snapshot()):
                self.trading_mode._bybe_permit = None
                return
        except Exception:
            self.trading_mode._bybe_permit = None
            return
        await super().ensure_index()

    async def cancel_traded_pairs_open_orders_if_any(self):
        # This paper-validation path never cancels existing orders.
        if trading_api.get_open_orders(self.exchange_manager):
            raise ValueError("Open orders appeared before rebalance")
        return None

    async def _trigger_rebalance(self, rebalance_details, dependencies):
        permit = self.trading_mode._bybe_permit
        if permit is None or time.monotonic() > permit["expires"]:
            self.trading_mode._bybe_permit = None
            return
        if "details" in permit:
            return
        if not paper_spot_only(self.exchange_manager):
            self.trading_mode._bybe_permit = None
            return
        details = dict(rebalance_details)
        permit["details"] = copy.deepcopy(details)
        details["_bybe_permit_id"] = permit["id"]
        await super()._trigger_rebalance(details, dependencies)

    async def _submit_validated_targets(self, targets, snapshot, freshness_budget):
        if not 0 < freshness_budget:
            return
        if not paper_spot_only(self.exchange_manager):
            return
        if not bybe_safety.same_holdings(snapshot, self._holdings_snapshot()):
            return
        if self.trading_mode.rebalance_actions_planner is None:
            return
        self.trading_mode.ratio_per_asset = {
            asset: {copy_enums.DistributionKeys.NAME: asset,
                    copy_enums.DistributionKeys.VALUE: weight}
            for asset, weight in targets.items()
        }
        self.trading_mode.total_ratio_per_asset = decimal.Decimal(100)
        reference = trading_api.get_portfolio_reference_market(self.exchange_manager)
        # Reference currency is already included by the planner, not a trading pair.
        self.trading_mode.indexed_coins = sorted(asset for asset in targets if asset != reference)
        # The parent's initial-distribution refresh would overwrite this validated target.
        self.trading_mode.requires_initializing_appropriate_coins_distribution = False
        self.trading_mode._bybe_permit = {
            "id": time.monotonic_ns(),
            "expires": time.monotonic() + min(bybe_safety.PERMIT_TTL, freshness_budget),
            "holdings": copy.deepcopy(snapshot),
            "targets": copy.deepcopy(self.trading_mode.ratio_per_asset),
        }
        try:
            await self.ensure_index()
        except BaseException:
            self.trading_mode._bybe_permit = None
            raise


def paper_spot_only(exchange_manager):
    return (trading_api.is_trader_simulated(exchange_manager) is True
            and exchange_manager.is_future is False
            and exchange_manager.is_option is False)


def portfolio_snapshot(exchange_manager):
    if trading_api.get_open_orders(exchange_manager):
        raise ValueError("Open orders present; paper authorization refused")
    portfolio = trading_api.get_portfolio(exchange_manager)
    return {asset: bybe_safety.decimal_value(amount.total if hasattr(amount, "total")
            else amount["total"] if isinstance(amount, dict) else amount)
            for asset, amount in portfolio.items()}


class AIIndexTradingModeConsumer(index_trading.IndexTradingModeConsumer):
    @classmethod
    def get_should_cancel_loaded_orders(cls):
        return False

    async def create_new_orders(self, symbol, final_note, state, **kwargs):
        permit = self.trading_mode._bybe_permit
        details = kwargs.get(self.CREATE_ORDER_DATA_PARAM, {})
        if (not paper_spot_only(self.exchange_manager)
                or permit is None or not isinstance(details, dict)
                or details.get("_bybe_permit_id") != permit["id"]
                or time.monotonic() > permit["expires"]
                or state != trading_enums.EvaluatorStates.NEUTRAL.value
                or self.trading_mode.is_processing_rebalance):
            self.logger.warning("BYBE rejected missing, expired or non-paper authorization")
            return []
        # Consume before the first await. A replay cannot reach the order boundary.
        self.trading_mode._bybe_permit = None
        submitted = {k: v for k, v in details.items() if k != "_bybe_permit_id"}
        if ("details" not in permit or submitted != permit["details"]
                or permit["targets"] != self.trading_mode.ratio_per_asset):
            return []
        try:
            if not bybe_safety.same_holdings(permit["holdings"], portfolio_snapshot(self.exchange_manager)):
                return []
        except Exception:
            return []
        kwargs[self.CREATE_ORDER_DATA_PARAM] = submitted
        return await super().create_new_orders(symbol, final_note, state, **kwargs)


class AIIndexTradingMode(index_trading.IndexTradingMode):
    MODE_PRODUCER_CLASSES = [AIIndexTradingModeProducer]
    MODE_CONSUMER_CLASSES = [AIIndexTradingModeConsumer]

    # AI-specific config keys
    MODEL_KEY = "model"
    TEMPERATURE_KEY = "temperature"
    MAX_TOKENS_KEY = "max_tokens"
    LOG_AI_DECISIONS_KEY = "log_ai_decisions"
    USE_DEEP_AGENT_KEY = "use_deep_agent"

    async def single_exchange_process_health_check(self, chained_orders, tickers):
        return []

    def __init__(self, config, exchange_manager):
        super().__init__(config, exchange_manager)
        self._bybe_permit = None

    async def single_exchange_process_optimize_initial_portfolio(self, sellable_assets, target_asset, tickers):
        self.logger.warning("BYBE manual optimization blocked during paper validation")
        return []

    def init_user_inputs(self, inputs: dict) -> None:
        """
        Initialize user inputs for AI configuration.
        """
        super().init_user_inputs(inputs)

        # AI Model Configuration
        self.UI.user_input(
            self.MODEL_KEY,
            commons_enums.UserInputTypes.TEXT,
            inputs.get(self.MODEL_KEY),
            inputs,
            title="LLM model to use for AI strategy.",
        )

        self.UI.user_input(
            self.TEMPERATURE_KEY,
            commons_enums.UserInputTypes.FLOAT,
            inputs.get(self.TEMPERATURE_KEY),
            inputs,
            min_val=0.0,
            max_val=1.0,
            title="Temperature for AI randomness (0.0 = deterministic, 1.0 = creative).",
        )

        self.UI.user_input(
            self.MAX_TOKENS_KEY,
            commons_enums.UserInputTypes.INT,
            inputs.get(self.MAX_TOKENS_KEY),
            inputs,
            min_val=500,
            max_val=4000,
            title="Maximum tokens for AI response.",
        )

        self.UI.user_input(
            self.LOG_AI_DECISIONS_KEY,
            commons_enums.UserInputTypes.BOOLEAN,
            inputs.get(self.LOG_AI_DECISIONS_KEY),
            inputs,
            title="Log debate/judge decisions at INFO (verbose).",
        )

        self.UI.user_input(
            self.USE_DEEP_AGENT_KEY,
            commons_enums.UserInputTypes.BOOLEAN,
            inputs.get(self.USE_DEEP_AGENT_KEY, False),
            inputs,
            title="Use Deep Agent implementation (requires deepagents package). Default: use traditional AI agent.",
        )
