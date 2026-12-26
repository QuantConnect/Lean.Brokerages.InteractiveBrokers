/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using IBApi;
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.InteractiveBrokers;
using QuantConnect.Orders;
using QuantConnect.Tests.Engine.DataFeeds;
using IB = QuantConnect.Brokerages.InteractiveBrokers.Client;

namespace QuantConnect.Tests.Brokerages.InteractiveBrokers
{
    [TestFixture]
    public class InteractiveBrokersBrokerageHandleErrorTests
    {
        // error 300 ("Can't find EId with tickerId:N") is IB rejecting a cancelMktData for a ticker
        // it has no active subscription for. It must only be suppressed when it targets a market-data
        // ticker we have already unsubscribed (the async cancelMktData races the removal, common during
        // teardown); a 300 for a ticker we still believe is active must still surface to the user.
        [TestCase(false, 0, TestName = "HandleError_Code300_ForUnsubscribedTicker_IsIgnored")]
        [TestCase(true, 1, TestName = "HandleError_Code300_ForSubscribedTicker_IsSurfaced")]
        public void HandleErrorSuppressesCode300OnlyForUnsubscribedTickers(bool stillSubscribed, int expectedMessageCount)
        {
            using var brokerage = new InteractiveBrokersBrokerage();
            const int tickerId = 12;

            // seed the request information for the ticker as a market-data subscription request
            var requestInformationType = typeof(InteractiveBrokersBrokerage).GetNestedType("RequestInformation", BindingFlags.NonPublic);
            var requestType = typeof(InteractiveBrokersBrokerage).GetNestedType("RequestType", BindingFlags.NonPublic);
            var requestInformation = Activator.CreateInstance(requestInformationType);
            requestInformationType.GetProperty("RequestId").SetValue(requestInformation, tickerId);
            requestInformationType.GetProperty("RequestType").SetValue(requestInformation, Enum.Parse(requestType, "Subscription"));
            requestInformationType.GetProperty("Message").SetValue(requestInformation, $"[Id={tickerId}] Subscribe: HSI (IND HSI HKD hkfe   0 )");
            ((IDictionary)GetPrivateFieldValue(brokerage, "_requestInformation"))[tickerId] = requestInformation;

            if (stillSubscribed)
            {
                // ticker still tracked: the 300 is unexpected and must be surfaced
                var subscriptionEntryType = typeof(InteractiveBrokersBrokerage).GetNestedType("SubscriptionEntry", BindingFlags.NonPublic);
                var subscriptionEntry = Activator.CreateInstance(subscriptionEntryType);
                ((IDictionary)GetPrivateFieldValue(brokerage, "_subscribedTickers"))[tickerId] = subscriptionEntry;
            }

            var messages = new List<BrokerageMessageEvent>();
            void OnMessage(object _, BrokerageMessageEvent message) => messages.Add(message);
            brokerage.Message += OnMessage;

            var errorEvent = new IB.ErrorEventArgs(
                id: tickerId,
                time: 0,
                code: 300,
                message: "Can't find EId with tickerId:12");
            brokerage.HandleError(this, errorEvent);

            brokerage.Message -= OnMessage;

            Assert.AreEqual(expectedMessageCount, messages.Count(m => m.Code == "300"));
        }

        // errors rejecting an order request must invalidate the order and release the thread waiting
        // for the order response, otherwise the wait times out five minutes later and stops the
        // algorithm with 'Timeout waiting for brokerage response' instead of the actual reason.
        // - 200 ("No security definition", e.g. a delisted symbol), see https://github.com/QuantConnect/Lean.Brokerages.InteractiveBrokers/issues/25
        // - 460 ("No trading permissions"), see https://github.com/QuantConnect/Lean.Brokerages.InteractiveBrokers/issues/93
        [TestCase(200, "No security definition has been found for the request")]
        [TestCase(460, "No trading permissions.")]
        public void HandleErrorOrderRejectionInvalidatesOrderAndReleasesPendingResponse(int errorCode, string errorMessage)
        {
            using var brokerage = new InteractiveBrokersBrokerage();
            const int ibOrderId = 2;

            var orderProvider = new OrderProvider();
            var order = new MarketOrder(Symbols.SPY, 23580, DateTime.UtcNow);
            orderProvider.Add(order);
            order.BrokerId.Add("2");
            SetPrivateFieldValue(brokerage, "_orderProvider", orderProvider);

            using var pendingResponseEvent = new ManualResetEventSlim(false);
            var pendingOrderResponses = (IDictionary)GetPrivateFieldValue(brokerage, "_pendingOrderResponse");
            pendingOrderResponses[ibOrderId] = pendingResponseEvent;
            SeedRequestInformation(brokerage, ibOrderId, "PlaceOrder", Symbols.SPY);

            List<BrokerageMessageEvent> messages = [];
            List<OrderEvent> orderEvents = [];
            brokerage.Message += (_, message) => messages.Add(message);
            brokerage.OrdersStatusChanged += (_, events) => orderEvents.AddRange(events);

            brokerage.HandleError(this, new IB.ErrorEventArgs(
                id: ibOrderId,
                time: 0,
                code: errorCode,
                message: errorMessage));

            Assert.IsTrue(pendingResponseEvent.IsSet);
            Assert.IsFalse(pendingOrderResponses.Contains(ibOrderId));
            Assert.AreEqual(1, orderEvents.Count(e => e.OrderId == order.Id && e.Status == OrderStatus.Invalid));
            // with no algorithm attached the rejections are surfaced with Error severity, note that a 200 is
            // downgraded to a Warning when the algorithm has 'IgnoreUnknownAssetHoldings' enabled (the default)
            Assert.AreEqual(1, messages.Count(m => m.Code == errorCode.ToStringInvariant() && m.Type == BrokerageMessageType.Error));
        }

        [TestCase(OrderStatus.Submitted, false)]
        [TestCase(OrderStatus.UpdateSubmitted, false)]
        [TestCase(OrderStatus.Submitted, true)]
        public void RejectedModificationKeepsTheOriginalOrderOpen(OrderStatus status, bool awaitingUpdate)
        {
            using var brokerage = new InteractiveBrokersBrokerage();
            const int ibOrderId = 945;
            var orderProvider = new OrderProvider();
            var order = new StopMarketOrder(Symbols.SPY, -10, 100m, DateTime.UtcNow) { Status = status };
            orderProvider.Add(order);
            order.BrokerId.Add(ibOrderId.ToStringInvariant());
            SetPrivateFieldValue(brokerage, "_orderProvider", orderProvider);
            SeedRequestInformation(brokerage, ibOrderId, "UpdateOrder", Symbols.SPY);

            // IB can send Submitted before the rejection, consuming the update marker.
            var updates = (IDictionary)GetPrivateFieldValue(brokerage, "_orderUpdates");
            using var response = new ManualResetEventSlim(false);
            var pending = (IDictionary)GetPrivateFieldValue(brokerage, "_pendingOrderResponse");
            if (awaitingUpdate)
            {
                updates[order.Id] = order.Id;
                pending[ibOrderId] = response;
            }

            List<OrderEvent> events = [];
            brokerage.OrdersStatusChanged += (_, batch) => events.AddRange(batch);
            brokerage.HandleError(this, new IB.ErrorEventArgs(ibOrderId, 0, 201, "Invalid stop trigger price"));

            var rejection = events.Single();
            Assert.AreEqual(order.Id, rejection.OrderId);
            Assert.AreEqual(status == OrderStatus.UpdateSubmitted ? OrderStatus.Submitted : status, rejection.Status);
            StringAssert.Contains("201", rejection.Message);
            StringAssert.Contains("Invalid stop trigger price", rejection.Message);
            Assert.IsFalse(updates.Contains(order.Id));
            if (awaitingUpdate)
            {
                Assert.IsTrue(response.IsSet);
                Assert.IsFalse(pending.Contains(ibOrderId));
            }
        }

        [TestCase(OrderStatus.Submitted, "OCA group is already filled", OrderStatus.Canceled)]
        [TestCase(OrderStatus.Filled, "Order rejected", null)]
        [TestCase(OrderStatus.PartiallyFilled, "Order rejected", null)]
        public void UpdateRejectionDoesNotReopenOrdersOrReportAnotherFill(OrderStatus status, string message, OrderStatus? expected)
        {
            using var brokerage = new InteractiveBrokersBrokerage();
            var provider = new OrderProvider();
            var order = new LimitOrder(Symbols.SPY, 1, 100m, DateTime.UtcNow) { Status = status };
            provider.Add(order);
            order.BrokerId.Add("945");
            SetPrivateFieldValue(brokerage, "_orderProvider", provider);
            SeedRequestInformation(brokerage, 945, "UpdateOrder", Symbols.SPY);

            List<OrderEvent> events = [];
            brokerage.OrdersStatusChanged += (_, batch) => events.AddRange(batch);
            List<BrokerageMessageEvent> messages = [];
            brokerage.Message += (_, notification) => messages.Add(notification);
            brokerage.HandleError(this, new IB.ErrorEventArgs(945, 0, 201, message));

            Assert.AreEqual(expected, events.SingleOrDefault()?.Status);
            Assert.AreEqual(BrokerageMessageType.Warning, messages.Single(m => m.Code == "201").Type);
        }

        // IB answers a cancellation it cannot honor with one of two sibling codes: 10147 ("OrderId <id> that
        // needs to be cancelled is not found.") when the id is not in its open order book at all, and 10148
        // ("...can not be cancelled, state: <state>") when it is but is already in a terminal state. Both
        // answer the CancelOrder request within milliseconds and both leave nothing left to wait for, so both
        // must release the thread parked in CancelOrder and invalidate the order. Only 10148 did: a 10147 was
        // merely surfaced as a warning, so the wait expired 'ib-response-timeout' later and stopped the
        // algorithm with 'Timeout waiting for brokerage response'.
        // See https://github.com/QuantConnect/Lean.Brokerages.InteractiveBrokers/issues/93
        // A 10148 for an order already pending cancel or canceled is not a rejection though: IB canceled it on its own, like the
        // remaining orders of an OCA group, and reports it as an order status, so it releases the thread without invalidating.
        [TestCase(10147, "OrderId 141 that needs to be cancelled is not found.", true)]
        [TestCase(10148, "OrderId 141 that needs to be cancelled can not be cancelled, state: Inactive.", true)]
        [TestCase(10148, "OrderId 141 that needs to be cancelled can not be cancelled, state: Cancelled.", false)]
        [TestCase(10148, "OrderId 141 that needs to be cancelled can not be cancelled, state: PendingCancel.", false)]
        public void HandleErrorCancellationRejectionInvalidatesOrderAndReleasesPendingResponse(int errorCode, string errorMessage, bool invalidates)
        {
            using var brokerage = new InteractiveBrokersBrokerage();
            const int ibOrderId = 141;

            var orderProvider = new OrderProvider();
            var order = new MarketOrder(Symbols.SPY, 1, DateTime.UtcNow);
            order.BrokerId.Add(ibOrderId.ToStringInvariant());
            orderProvider.Add(order);
            SetPrivateFieldValue(brokerage, "_orderProvider", orderProvider);

            using var pendingResponseEvent = new ManualResetEventSlim(false);
            var pendingOrderResponses = (IDictionary)GetPrivateFieldValue(brokerage, "_pendingOrderResponse");
            pendingOrderResponses[ibOrderId] = pendingResponseEvent;
            SeedRequestInformation(brokerage, ibOrderId, "CancelOrder", Symbols.SPY);

            List<BrokerageMessageEvent> messages = [];
            List<OrderEvent> orderEvents = [];
            brokerage.Message += (_, message) => messages.Add(message);
            brokerage.OrdersStatusChanged += (_, events) => orderEvents.AddRange(events);

            brokerage.HandleError(this, new IB.ErrorEventArgs(
                id: ibOrderId,
                time: 0,
                code: errorCode,
                message: errorMessage));

            Assert.IsTrue(pendingResponseEvent.IsSet, "the thread waiting in CancelOrder was not released");
            Assert.IsFalse(pendingOrderResponses.Contains(ibOrderId));
            var expectedOrderEvents = invalidates ? 1 : 0;
            Assert.AreEqual(expectedOrderEvents, orderEvents.Count);
            Assert.AreEqual(expectedOrderEvents, orderEvents.Count(e => e.OrderId == order.Id && e.Status == OrderStatus.Invalid
                && e.Message.StartsWith($"{errorCode} - {errorMessage}", StringComparison.Ordinal)));
            // both are filtered codes: the rejection reaches the user as the order event above, not as a message
            Assert.IsEmpty(messages.Where(m => m.Code == errorCode.ToStringInvariant()));
        }

        // the 200 message is deduped per symbol when 'IgnoreUnknownAssetHoldings' is enabled (the default), for
        // instance the market data subscription of a delisted symbol is rejected with a 200 before any order for
        // it is placed. That dedup must not skip the order invalidation: it left the pending order response
        // unreleased, so an algorithm holding a symbol IB cannot resolve was still stopped by the response
        // timeout with 'Timeout waiting for brokerage response' instead of getting the rejection on the order.
        [Test]
        public void HandleErrorInvalidatesEveryOrderRejectedWithNoSecurityDefinition()
        {
            const string errorMessage = "No security definition has been found for the request";

            using var brokerage = new InteractiveBrokersBrokerage();
            var algorithm = new AlgorithmStub();
            Assert.IsTrue(algorithm.Settings.IgnoreUnknownAssetHoldings, "the message dedup under test requires this setting enabled");
            SetPrivateFieldValue(brokerage, "_algorithm", algorithm);

            var orderProvider = new OrderProvider();
            SetPrivateFieldValue(brokerage, "_orderProvider", orderProvider);

            List<BrokerageMessageEvent> messages = [];
            List<OrderEvent> orderEvents = [];
            brokerage.Message += (_, message) => messages.Add(message);
            brokerage.OrdersStatusChanged += (_, events) => orderEvents.AddRange(events);

            // the market data subscription for the symbol is rejected first, registering it as an unsupported asset
            const int tickerId = 1;
            SeedRequestInformation(brokerage, tickerId, "Subscription", Symbols.SPY);
            brokerage.HandleError(this, new IB.ErrorEventArgs(id: tickerId, time: 0, code: 200, message: errorMessage));

            Assert.IsEmpty(orderEvents, "the market data request rejection is not an order rejection");

            // now every order for that same symbol gets rejected with the very same error
            var pendingOrderResponses = (IDictionary)GetPrivateFieldValue(brokerage, "_pendingOrderResponse");
            for (var ibOrderId = 2; ibOrderId <= 3; ibOrderId++)
            {
                var order = new MarketOrder(Symbols.SPY, 1, DateTime.UtcNow);
                order.BrokerId.Add(ibOrderId.ToStringInvariant());
                orderProvider.Add(order);

                using var pendingResponseEvent = new ManualResetEventSlim(false);
                pendingOrderResponses[ibOrderId] = pendingResponseEvent;
                SeedRequestInformation(brokerage, ibOrderId, "PlaceOrder", Symbols.SPY);

                orderEvents.Clear();
                brokerage.HandleError(this, new IB.ErrorEventArgs(id: ibOrderId, time: 0, code: 200, message: errorMessage));

                Assert.IsTrue(pendingResponseEvent.IsSet, $"the pending response of order {ibOrderId} was not released");
                Assert.IsFalse(pendingOrderResponses.Contains(ibOrderId));
                Assert.AreEqual(1, orderEvents.Count(e => e.Status == OrderStatus.Invalid), $"order {ibOrderId} was not invalidated");
                StringAssert.StartsWith($"200 - {errorMessage}", orderEvents.Single().Message);
            }

            // the user facing message is still emitted a single time for the symbol
            Assert.AreEqual(1, messages.Count(m => m.Code == "200"));
            Assert.AreEqual(BrokerageMessageType.Warning, messages.Single(m => m.Code == "200").Type);
        }

        // unlike the codes in InvalidatingCodes, which always answer an order request, error 200 answers any
        // request type, so it is only an order rejection when we know it is answering an order request: for a
        // contract details, market data or history request there is no order to invalidate, and neither there
        // is when the request is not tracked at all. The codes in the collection keep invalidating regardless.
        [TestCase(200, "Subscription", false, TestName = "HandleError_Code200_OnNonOrderRequest_DoesNotInvalidate")]
        [TestCase(200, "ContractDetails", false, TestName = "HandleError_Code200_OnContractDetailsRequest_DoesNotInvalidate")]
        [TestCase(200, null, false, TestName = "HandleError_Code200_WithoutRequestInformation_DoesNotInvalidate")]
        [TestCase(200, "PlaceOrder", true, TestName = "HandleError_Code200_OnOrderRequest_Invalidates")]
        [TestCase(200, "CancelOrder", true, TestName = "HandleError_Code200_OnCancelRequest_Invalidates")]
        [TestCase(201, "PlaceOrder", true, TestName = "HandleError_Code201_OnNewOrder_Invalidates")]
        [TestCase(201, "Subscription", true, TestName = "HandleError_Code201_OnNonOrderRequest_StillInvalidates")]
        [TestCase(10008, "History", true, TestName = "HandleError_Code10008_OnHistoryRequest_StillInvalidates")]
        [TestCase(460, null, true, TestName = "HandleError_Code460_WithoutRequestInformation_Invalidates")]
        // the cancellation of an order whose id was assigned in a previous session, the case the gateway
        // auto-restart creates, is answered with a 10147 for a request we may no longer be tracking
        [TestCase(10147, null, true, TestName = "HandleError_Code10147_WithoutRequestInformation_Invalidates")]
        public void HandleErrorInvalidatesError200OnlyWhenItAnswersAnOrderRequest(int errorCode, string requestType, bool expectedInvalidation)
        {
            const int requestId = 7;

            using var brokerage = new InteractiveBrokersBrokerage();

            var orderProvider = new OrderProvider();
            var order = new MarketOrder(Symbols.SPY, 1, DateTime.UtcNow);
            order.BrokerId.Add(requestId.ToStringInvariant());
            orderProvider.Add(order);
            SetPrivateFieldValue(brokerage, "_orderProvider", orderProvider);

            using var pendingResponseEvent = new ManualResetEventSlim(false);
            var pendingOrderResponses = (IDictionary)GetPrivateFieldValue(brokerage, "_pendingOrderResponse");
            pendingOrderResponses[requestId] = pendingResponseEvent;
            if (requestType != null)
            {
                SeedRequestInformation(brokerage, requestId, requestType, Symbols.SPY);
            }

            List<OrderEvent> orderEvents = [];
            brokerage.OrdersStatusChanged += (_, events) => orderEvents.AddRange(events);

            brokerage.HandleError(this, new IB.ErrorEventArgs(id: requestId, time: 0, code: errorCode, message: "some rejection"));

            Assert.AreEqual(expectedInvalidation, pendingResponseEvent.IsSet);
            Assert.AreEqual(expectedInvalidation ? 1 : 0, orderEvents.Count(e => e.Status == OrderStatus.Invalid));
        }

        // with 'IgnoreUnknownAssetHoldings' disabled the 200 is not downgraded to a warning, so on top of
        // invalidating the order the rejection is surfaced with Error severity, which stops the algorithm
        [Test]
        public void HandleErrorSurfacesNoSecurityDefinitionAsErrorWhenNotIgnoringUnknownAssetHoldings()
        {
            const int ibOrderId = 2;

            using var brokerage = new InteractiveBrokersBrokerage();
            var algorithm = new AlgorithmStub();
            algorithm.Settings.IgnoreUnknownAssetHoldings = false;
            SetPrivateFieldValue(brokerage, "_algorithm", algorithm);

            var orderProvider = new OrderProvider();
            var order = new MarketOrder(Symbols.SPY, 1, DateTime.UtcNow);
            order.BrokerId.Add(ibOrderId.ToStringInvariant());
            orderProvider.Add(order);
            SetPrivateFieldValue(brokerage, "_orderProvider", orderProvider);

            using var pendingResponseEvent = new ManualResetEventSlim(false);
            var pendingOrderResponses = (IDictionary)GetPrivateFieldValue(brokerage, "_pendingOrderResponse");
            pendingOrderResponses[ibOrderId] = pendingResponseEvent;
            SeedRequestInformation(brokerage, ibOrderId, "PlaceOrder", Symbols.SPY);

            List<BrokerageMessageEvent> messages = [];
            List<OrderEvent> orderEvents = [];
            brokerage.Message += (_, message) => messages.Add(message);
            brokerage.OrdersStatusChanged += (_, events) => orderEvents.AddRange(events);

            brokerage.HandleError(this, new IB.ErrorEventArgs(
                id: ibOrderId,
                time: 0,
                code: 200,
                message: "No security definition has been found for the request"));

            Assert.IsTrue(pendingResponseEvent.IsSet);
            Assert.AreEqual(1, orderEvents.Count(e => e.Status == OrderStatus.Invalid));
            Assert.AreEqual(BrokerageMessageType.Error, messages.Single(m => m.Code == "200").Type);
        }

        // IB answers a CFD market data request it serves from the underlying with a re-route. Requesting the
        // underlying with the CFD request's id is rejected with a fatal 322 ("Duplicate ticker id") whenever IB
        // still holds the CFD request open, as it did after a gateway restart, so the CFD request is cancelled and
        // the re-routed request takes a new id, carrying the subscription over to it. A repeated re-route is ignored.
        [Test]
        public void MarketDataReRouteRequestsTheUnderlyingWithANewTickerId()
        {
            const int cfdTickerId = 40;
            const int nextValidId = 41;
            using var brokerage = CreateReRouteBrokerage(cfdTickerId, nextValidId, out var socket, out var symbol, out var subscriptionEntry);
            var subscribedTickers = (IDictionary)GetPrivateFieldValue(brokerage, "_subscribedTickers");
            var subscribedSymbols = (IDictionary)GetPrivateFieldValue(brokerage, "_subscribedSymbols");

            var reRoute = new IB.RerouteMarketDataRequestEventArgs(cfdTickerId, 123456, "NASDAQ");
            InvokeHandleMarketDataReRoute(brokerage, reRoute);

            CollectionAssert.AreEqual(new[] { (CancelMarketData, cfdTickerId), (RequestMarketData, nextValidId) }, socket.Requests);
            Assert.AreEqual(nextValidId, subscribedSymbols[symbol]);
            Assert.IsFalse(subscribedTickers.Contains(cfdTickerId));
            Assert.AreSame(subscriptionEntry, subscribedTickers[nextValidId]);
            Assert.IsTrue(((IDictionary)GetPrivateFieldValue(brokerage, "_requestInformation")).Contains(nextValidId));

            // IB re-routing the same CFD request again doesn't request the underlying a second time
            InvokeHandleMarketDataReRoute(brokerage, reRoute);

            Assert.AreEqual(2, socket.Requests.Count);
            Assert.AreEqual(nextValidId + 1, GetPrivateFieldValue(brokerage, "_nextValidId"));
            Assert.AreEqual(nextValidId, subscribedSymbols[symbol]);
            Assert.AreEqual(1, subscribedTickers.Count);
        }

        // Unsubscribe cancels the request id it finds for the symbol, so when it takes the symbol while its CFD
        // request is being re-routed, it cancels only the CFD request and the re-route must cancel its own request
        [Test]
        public void MarketDataReRouteRacingAnUnsubscribeCancelsTheReRoutedRequest()
        {
            const int cfdTickerId = 40;
            const int nextValidId = 41;
            using var brokerage = CreateReRouteBrokerage(cfdTickerId, nextValidId, out var socket, out var symbol, out _);
            var subscribedTickers = (IDictionary)GetPrivateFieldValue(brokerage, "_subscribedTickers");
            var subscribedSymbols = (IDictionary)GetPrivateFieldValue(brokerage, "_subscribedSymbols");

            // Unsubscribe took the symbol and is about to cancel the CFD request and remove its ticker
            subscribedSymbols.Remove(symbol);

            InvokeHandleMarketDataReRoute(brokerage, new IB.RerouteMarketDataRequestEventArgs(cfdTickerId, 123456, "NASDAQ"));

            CollectionAssert.AreEqual(
                new[] { (CancelMarketData, cfdTickerId), (RequestMarketData, nextValidId), (CancelMarketData, nextValidId) },
                socket.Requests);
            Assert.IsEmpty(subscribedSymbols);
            Assert.IsEmpty(subscribedTickers);
            Assert.IsEmpty((IDictionary)GetPrivateFieldValue(brokerage, "_subscriptionTimes"));
        }

        // the same race as above, with the re-route coming in while Unsubscribe waits out the minimum subscription
        // time: Unsubscribe must still report success, else the subscription manager keeps the symbol as subscribed
        // and adding it again never reaches the brokerage
        [Test]
        public void UnsubscribeRacedByAMarketDataReRouteSucceeds()
        {
            const int cfdTickerId = 40;
            const int nextValidId = 41;
            using var brokerage = CreateReRouteBrokerage(cfdTickerId, nextValidId, out var socket, out var symbol, out _);

            var unsubscribe = typeof(InteractiveBrokersBrokerage).GetMethod("Unsubscribe", BindingFlags.NonPublic | BindingFlags.Instance,
                [typeof(IEnumerable<Symbol>)]);
            var unsubscribeTask = Task.Run(() => (bool)unsubscribe.Invoke(brokerage, [new[] { symbol }]));

            // the CFD was subscribed just now, so Unsubscribe took the symbol and is waiting before it cancels
            Assert.IsTrue(SpinWait.SpinUntil(() => ((IDictionary)GetPrivateFieldValue(brokerage, "_subscribedSymbols")).Count == 0, 1000));
            InvokeHandleMarketDataReRoute(brokerage, new IB.RerouteMarketDataRequestEventArgs(cfdTickerId, 123456, "NASDAQ"));

            Assert.IsTrue(unsubscribeTask.Wait(TimeSpan.FromSeconds(10)));
            Assert.IsTrue(unsubscribeTask.Result);
            CollectionAssert.AreEqual(
                new[] { (CancelMarketData, cfdTickerId), (RequestMarketData, nextValidId), (CancelMarketData, nextValidId), (CancelMarketData, cfdTickerId) },
                socket.Requests);
            Assert.IsEmpty((IDictionary)GetPrivateFieldValue(brokerage, "_subscribedTickers"));
        }

        private const int RequestMarketData = 1;
        private const int CancelMarketData = 2;

        private static InteractiveBrokersBrokerage CreateReRouteBrokerage(int cfdTickerId, int nextValidId, out RecordingClientSocket socket,
            out Symbol symbol, out object subscriptionEntry)
        {
            var brokerage = new InteractiveBrokersBrokerage();
            var client = new IB.InteractiveBrokersClient(new EReaderMonitorSignal());
            socket = new RecordingClientSocket(client);
            SetPrivateFieldValue(client, "<ClientSocket>k__BackingField", socket);
            SetPrivateFieldValue(brokerage, "_client", client);
            SetPrivateFieldValue(brokerage, "_nextValidId", nextValidId);
            // with delayed streaming data enabled in the configuration each market data request is preceded by a market data type request
            SetPrivateFieldValue(brokerage, "_enableDelayedStreamingData", false);

            symbol = Symbol.Create("SMH", SecurityType.Cfd, Market.InteractiveBrokers);
            var subscriptionEntryType = typeof(InteractiveBrokersBrokerage).GetNestedType("SubscriptionEntry", BindingFlags.NonPublic);
            subscriptionEntry = Activator.CreateInstance(subscriptionEntryType);
            subscriptionEntryType.GetProperty("Symbol").SetValue(subscriptionEntry, symbol);
            ((IDictionary)GetPrivateFieldValue(brokerage, "_subscribedTickers"))[cfdTickerId] = subscriptionEntry;
            ((IDictionary)GetPrivateFieldValue(brokerage, "_subscribedSymbols"))[symbol] = cfdTickerId;
            ((IDictionary)GetPrivateFieldValue(brokerage, "_subscriptionTimes"))[cfdTickerId] = DateTime.UtcNow;
            SeedRequestInformation(brokerage, cfdTickerId, "Subscription", symbol);
            return brokerage;
        }

        private static void InvokeHandleMarketDataReRoute(InteractiveBrokersBrokerage brokerage, IB.RerouteMarketDataRequestEventArgs reRoute)
        {
            typeof(InteractiveBrokersBrokerage)
                .GetMethod("HandleMarketDataReRoute", BindingFlags.NonPublic | BindingFlags.Instance)
                .Invoke(brokerage, [null, reRoute]);
        }

        /// <summary>
        /// A connected IB client socket recording the message id and ticker id of each request instead of sending it
        /// </summary>
        private class RecordingClientSocket : EClientSocket
        {
            public List<(int MessageId, int TickerId)> Requests { get; } = [];

            public RecordingClientSocket(EWrapper wrapper) : base(wrapper, new EReaderMonitorSignal())
            {
                isConnected = true;
                serverVersion = MinServerVer.PRICE_MGMT_ALGO;
            }

            protected override void CloseAndSend(BinaryWriter request, uint lengthPos)
            {
                var message = ((MemoryStream)request.BaseStream).ToArray();
                // the message follows its 4 byte length, its fields are null terminated: message id, version, ticker id, ...
                var fields = Encoding.ASCII.GetString(message, (int)lengthPos + 4, message.Length - (int)lengthPos - 4).Split('\0');
                Requests.Add((int.Parse(fields[0], CultureInfo.InvariantCulture), int.Parse(fields[2], CultureInfo.InvariantCulture)));
            }
        }

        private static void SeedRequestInformation(InteractiveBrokersBrokerage brokerage, int requestId, string requestType, Symbol symbol)
        {
            var requestInformationType = typeof(InteractiveBrokersBrokerage).GetNestedType("RequestInformation", BindingFlags.NonPublic);
            var requestTypeType = typeof(InteractiveBrokersBrokerage).GetNestedType("RequestType", BindingFlags.NonPublic);
            var requestInformation = Activator.CreateInstance(requestInformationType);
            requestInformationType.GetProperty("RequestId").SetValue(requestInformation, requestId);
            requestInformationType.GetProperty("RequestType").SetValue(requestInformation, Enum.Parse(requestTypeType, requestType));
            requestInformationType.GetProperty("AssociatedSymbol").SetValue(requestInformation, symbol);
            requestInformationType.GetProperty("Message").SetValue(requestInformation, $"[Id={requestId}] {requestType}: {symbol.Value}");
            ((IDictionary)GetPrivateFieldValue(brokerage, "_requestInformation"))[requestId] = requestInformation;
        }

        private static void SetPrivateFieldValue(object instance, string name, object value)
        {
            instance.GetType()
                .GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)
                .SetValue(instance, value);
        }

        private static object GetPrivateFieldValue(object instance, string name)
        {
            return instance.GetType()
                .GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)
                .GetValue(instance);
        }
    }
}
