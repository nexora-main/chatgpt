import os
import json
import time
import hmac
import asyncio
import aiohttp
import hashlib
import inspect
import traceback

from rich.live import Live
from zoneinfo import ZoneInfo
from datetime import datetime
from .rich_display import Display
from urllib.parse import urlencode


class Nexora:
      def __init__(self, nexora_host: str='http://127.0.0.1:8080'):
          # Set the default delay used by the application
          self.global_delay = 5

          # Initialize the collection used to track asynchronous tasks
          self.async_tasks = []

          # Initialize shared storage for P2P SELL orders
          self.sell_orders = {}

          # Initialize an empty dict to store all response bodies
          self.all_reponses = []

          # Attempt to assign a Display instance to a class attribute (invalid syntax)
          self.display = Display()

          # Initialize the wallet balance as unavailable
          self.wallet_balance = -1

          # Enable execution loop flag for runtime control flow
          self.execution_loop = True

          # Initialize the transferable balance as unavailable
          self.transfer_balance = -1

          # Initialize the aiohttp session reference as empty
          self.aiohttp_session = None

          # Initialize the SELL advertisement remark as None
          self.sell_ads_remark = None

          # Initialize the collection used to store received transactions
          self.transaction_history = []

          # Initialize the counter for pending P2P orders
          self.total_pending_orders = 0

          # Initialize an empty dictionary to cache transfer order details
          self.transfer_order_details = {}

          # Set the minimum spendable amount to ₦10.00
          self.min_spendable_amount = 10.00

          # Define the allowed delay between order payment and Credit Alert in milliseconds
          self.credit_alert_timeout = 30_000

          # Initialize a shared set of reserved transaction IDs
          self.reserved_transaction_ids = set()

          # Base endpoint for Bybit API requests
          self.bybit_api = "https://api.bybit.com"

          # Initialize an asyncio lock to control concurrent oppration for SELL orders
          self.orders_asyncio_lock = asyncio.Lock()

          # Create an asynchronous lock to synchronize access to the shared transaction dictionary
          self.shared_transaction_dictionary_lock = asyncio.Lock()

          # Define Lagos timezone configuration for localized datetime handling
          self.lagos_timezone = ZoneInfo("Africa/Lagos")

          # Store the timestamp of the most recent advertisement update
          self.last_ads_update_time = {'BUY': None, 'SELL': None}

          # Define the Nexora bill list API endpoint
          self.QueryBillList = f'{nexora_host}/api/query/bill/list'

          # Define the display template for BUY and SELL advertisement information
          self.ads_display_info = "BUY ADS: {{BUY_INFO}}\n\nSELL ADS: {{SELL_INFO}}"

          # Define the Nexora endpoint for retrieving and updating unified configuration data
          self.UnifiedConfiguration = f'{nexora_host}/api/unified/configuration'

          # Construct the Nexora cash-in order details API endpoint
          self.QueryCashInOrderDetail = f'{nexora_host}/api/query/cash/in/order/detail'

          # Set the endpoint for retrieving transfer order details
          self.QueryTransferOrderDetail = f'{nexora_host}/api/query/transfer/order/detail'

          # Define the private key used by the application
          self.PRIVATE_KEY = "11c60bead1a4587e64e18556d10cbc0712881a8471d1891d9cee77369f889cc0"


      def GEN_SIGN_HEADER(self):
          # Generate a cryptographically secure 12-byte nonce for AES-GCM encryption
          nonce = os.urandom(12).hex()

          # Generate the current Unix timestamp in microseconds
          timestamp = str(int(1_000_000 * datetime.now(self.lagos_timezone).timestamp()))

          # Construct the authentication string using the timestamp, private key, and nonce
          token = f"{timestamp}{self.PRIVATE_KEY}{nonce}"

          # Generate the SHA-256 hash of the authentication string
          signature = hashlib.sha256(token.encode()).hexdigest()

          # Generate a second SHA-256 hash using the token and the initial signature
          signature_v2 = hashlib.sha256((token + signature).encode()).hexdigest()

          # Construct the authentication headers for the outgoing request
          return {'nonce': nonce, 'signature': signature, 'timestamp': timestamp, 'signature-v2': signature_v2}


      async def query_transfer_order_detail(self, orderNo):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Generate the authentication headers for the outgoing request
              headers = self.GEN_SIGN_HEADER()

              # Construct the payload containing the transfer order number
              payload = {'orderId': orderNo}

              # Submit the transfer order details request to the Nexora API
              response = await self.main_request_handler('POST', headers, self.QueryTransferOrderDetail, json_payload=payload, nexora_request=True)

              # Check if the response is missing or indicates an unsuccessful operation
              if not response or not response.get('status'):
                 # Store the request URL and its corresponding response body
                 self.all_reponses.append({"request_url": self.QueryTransferOrderDetail, "response_body": response})

                 # Extract the API error message if the response is a dictionary, otherwise use a fallback message
                 error_message = response["respMsg"] if isinstance(response, dict) else "UnknownError"

                 # Emit the API error message through the Nexora status channel
                 self.emit_status_update('palmpay', f"{func_name}: " + error_message)

                 # Indicate that the operation failed
                 return None

              # Extract response data after successful validation
              receipt_dict, response_payload = {}, response['data']

              # Check if the response payload
              if not response_payload:
                 # Emit an error indicating that the API returned an empty response body
                 self.emit_status_update('palmpay', f"{func_name}: ResponseBodyIsEmpty")

                 # Return None to indicate that the operation failed
                 return None

              # Check if both the order number and order ID are missing or empty
              if not response_payload.get("orderNo") and not response_payload.get("orderId"):
                 # Return False to indicate that the operation failed
                 return False

              # Check if the transaction is an agent transfer
              if response_payload.get("agentTransactionTypeDesc") == "Agent Transfer":
                 # Skip processing agent transfer transactions
                 return False

              # Convert the transaction amount from kobo to naira
              amount = response_payload['payAmount'] / 100

              # Format the transaction amount with thousand separators and two decimal places
              receipt_dict['amount'] = f"{amount:.2f}"

              # Store the sender's name
              receipt_dict['name'] = response_payload["senderFullName"]

              # Extract the sender's bank name from the account details
              receipt_dict['bank'] = response_payload["senderBankName"]

              # Store the order status description in the receipt dictionary
              receipt_dict['status'] = response_payload["orderStatusDesc"]

              # Retrieve the timestamp indicating when the order was successfully completed
              order_success_timestamp = response_payload["orderSuccessTime"]

              # Convert the payment completion time into a timestamp
              receipt_dict["timestamp"] = order_success_timestamp

              # Extract the sender's account number from the account details
              receipt_dict['account_number'] = response_payload.get("senderPhone", "").removeprefix("02340")

              # Store the transaction remark
              receipt_dict["remark"] = response_payload["recipientRemark"] or response_payload["senderRemark"] or ""

              # Store the formatted payment completion time
              receipt_dict["payment_date"] = self.parse_payment_timestamp(order_success_timestamp, timestamp_to_date=True)

              # Return the populated transaction receipt
              return receipt_dict

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def query_cash_in_order_detail(self, order_id, trans_type, default_bank_info="Bank Transfer|012****789"):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Generate the authentication headers for the outgoing request
              headers = self.GEN_SIGN_HEADER()

              # Construct the payload containing the transfer order ID
              payload = {"orderId": order_id, "transType": trans_type}

              # Execute the GET request against the Nexora bill list endpoint
              response = await self.main_request_handler('POST', headers, self.QueryCashInOrderDetail, json_payload=payload, nexora_request=True)

              # Check if the response is missing or indicates an unsuccessful operation
              if not response or not response['status']:
                 # Store the request URL and its corresponding response body
                 self.all_reponses.append({"request_url": self.QueryCashInOrderDetail, "response_body": response})

                 # Extract the API error message if the response is a dictionary, otherwise use a fallback message
                 error_message = response["respMsg"] if isinstance(response, dict) else "UnknownError"

                 # Emit the API error message through the Nexora status channel
                 self.emit_status_update('palmpay', f"{func_name}: " + error_message)

                 # Indicate that the operation failed
                 return None

              # Extract response data after successful validation
              receipt_dict, response_payload = {}, response['data']

              # Check if the response payload
              if not response_payload:
                 # Emit an error indicating that the API returned an empty response body
                 self.emit_status_update('palmpay', f"{func_name}: ResponseBodyIsEmpty")

                 # Return None to indicate that the operation failed
                 return None

              # Check if both the order number and order ID are missing or empty
              if not response_payload.get("orderNo") and not response_payload.get("orderId"):
                 # Return False to indicate that the operation failed
                 return False

              # Convert the transaction amount from kobo to naira
              amount = (response_payload['orderAmount'] or response_payload['payeeAmount']) / 100

              # Store the order status description in the receipt dictionary
              receipt_dict['status'] = response_payload["orderStatusDesc"]

              # Format the transaction amount with thousand separators and two decimal places
              receipt_dict['amount'] = f"{amount:.2f}"

              # Iterate through the transaction details to extract receipt information
              for info in response_payload['secondContentDTOList']:
                  # Extract the transaction remark
                  if info["contentKey"] == "Remark":
                     # Store the transaction remark
                     receipt_dict["remark"] = info["contentValue"]

                  # Extract the transaction completion time
                  elif info["contentKey"] == "Completion Time":
                       # Store the formatted payment completion time
                       receipt_dict["payment_date"] = info["contentValue"]

                       # Convert the payment completion time into a timestamp
                       receipt_dict["timestamp"] = self.parse_payment_timestamp(info["contentValue"])

                  # Extract the sender's account information
                  elif info["contentKey"] == "Sender":
                       # Store the sender's name
                       receipt_dict['name'] = info["contentValue"]

                       # Check if the content sub-value contains a pipe separator
                       if '|' in (info.get("contentSubValue") or ""):
                          # Use the provided content sub-value as the account details
                          account_details = info.get("contentSubValue")

                       else:
                          # Fall back to the default bank account details
                          account_details = default_bank_info

                       # Extract the sender's bank name from the account details
                       receipt_dict['bank'] = account_details.split('|')[0]

                       # Extract the sender's account number from the account details
                       receipt_dict['account_number'] = account_details.split('|')[1]

              # Return the populated transaction receipt
              return receipt_dict

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      def parse_payment_timestamp(self, time, timestamp_to_date: bool=False, time_format="%H:%M, %b %d, %Y"):
          # Check if the input is a Unix timestamp that needs to be converted back to a date
          if timestamp_to_date:
             # Convert the Unix timestamp from milliseconds to seconds and create a Lagos datetime
             timestamp_date = datetime.fromtimestamp(time / 1_000, self.lagos_timezone)

             # Format the datetime back into the specified date string format
             return timestamp_date.strftime(time_format)

          # Parse the transfer timestamp using the specified date format
          timestamp_format = datetime.strptime(time.strip(), time_format)

          # Assign the Lagos timezone to the parsed datetime
          timestamp = timestamp_format.replace(tzinfo=self.lagos_timezone)

          # Convert the timezone-aware datetime to a Unix timestamp in milliseconds
          return int(timestamp.timestamp() * 1_000)


      async def fetch_transaction_history(self):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Generate the authentication headers for the outgoing request
              headers = self.GEN_SIGN_HEADER()

              # Execute the GET request against the Nexora bill list endpoint
              response = await self.main_request_handler('GET', headers, self.QueryBillList, nexora_request=True)

              # Check if the API response is missing or indicates a failed operation
              if not response or not response['status']:
                 # Store the request URL and its corresponding response body
                 self.all_reponses.append({"request_url": self.QueryBillList, "response_body": response})

                 # Extract the API error message if the response is a dictionary, otherwise use a fallback message
                 error_message = response["respMsg"] if isinstance(response, dict) else "UnknownError"

                 # Emit the API error message with the current function context
                 self.emit_status_update('palmpay', f"{func_name}: " + error_message)

                 # Indicate that the operation failed
                 return False

              # Reset the transaction history and extract the transaction list from the API response
              self.transaction_history, transactions = [], response["data"]["list"]

              # Check if the transaction history is empty
              if not transactions:
                 # Notify the status interface that the transaction history is empty
                 self.emit_status_update('palmpay', f"{func_name}: EmptyTransactionHistory")

                 # Indicate that the operation failed
                 return False

              # Iterate through the retrieved transfer transactions
              for transfer_orders in transactions:
                  # Skip outgoing transfers and process only incoming transactions
                  if transfer_orders["amountDirection"] == "out":
                     # Continue to the next transaction
                     continue

                  # Append the incoming transaction details to the transaction history
                  self.transaction_history.append(transfer_orders)

              # Indicate that the transaction history was successfully processed
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def test_run(self):
            # Execute the GET request against the Nexora bill list endpoint
            response = await self.fetch_transaction_history()

            for record in self.transaction_history:
                # Fetch the transfer order details, falling back to the cash-in order details if unavailable
                transaction_receipt = await self.query_transfer_order_detail(record["orderNo"]) or await self.query_cash_in_order_detail(record["orderNo"], record["transType"])

                print (json.dumps(transaction_receipt, indent=2))


      async def start(self):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Load and configure the support message
              self.mount_support_message()

              # Create and store the asynchronous HTTP client session
              self.aiohttp_session = await self.create_aiohttp_session()

              # Display the table with live updates at 4 refreshes per second
              with Live(self.display.generate_table(), refresh_per_second=self.global_delay) as live:
                   # Store the Live object for potential future updates
                   self.live_display = live

                   # Schedule the pending orders display task in the background
                   asyncio.create_task(self.display_pending_orders())

                   # Notify listeners that the initialization process has completed
                   self.emit_status_update('nexora', 'Initialization Completed')

                   # Continuously monitor and process pending P2P orders
                   while self.execution_loop:
                         # Save the current orders to persistent storage
                         self.save_orders()

                         # Check if the user configuration was mounted successfully
                         if not await self.mount_user_configuration():
                            # Stop processing if the configuration mounting failed
                            return False

                         # Run all four automation tasks concurrently and wait for them to complete
                         await asyncio.gather(
                           # Automatically process eligible asset withdrawals
                           self.auto_withdraw(),

                           # Automatically update the BUY advertisement
                           self.auto_update_buy_ads(),

                           # Automatically update the SELL advertisement
                           self.auto_update_sell_ads(),

                           # Process and update pending P2P orders
                           self.handler_pending_orders()
                         )

                         # Run the asynchronous countdown and wait until the configured delay
                         await self.countdown_wait()

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)

            # Handle a manual user interruption and exit gracefully
            except KeyboardInterrupt:
                   pass

            finally:
              # Close the active aiohttp session
              await self.close_sesson()


      async def countdown_wait(self):
            # Select the default execution delay
            remaining = self.global_delay

            # Continue counting down while time remains and execution is enabled
            while remaining > 0 and self.execution_loop:
                  # Convert the remaining seconds into whole hours and the leftover seconds
                  hours, remainder = divmod(remaining, 3600)

                  # Convert the leftover seconds into whole minutes and remaining seconds
                  minutes, seconds = divmod(remainder, 60)

                  # Format the remaining time as HH:MM:SS
                  countdown = f"{hours:02d}:{minutes:02d}:{seconds:02d}"

                  # Emit the current countdown through the System status channel
                  self.emit_status_update('system', f'Waiting: {countdown}')

                  # Decrease the remaining countdown duration
                  remaining -= 1

                  # Pause execution for one second
                  await asyncio.sleep(1)


      async def auto_update_buy_ads(self, bybit_fee: float=0.3, sec_deplay: int=60):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Check if the advertisement ID is numeric and automatic advertisement updates are enabled
              if not self.buy_ads_id.isdigit() or not self.auto_update_ads:
                 # Stop processing if the advertisement ID is invalid or automatic updates are disabled
                 return False

              # Retrieve the timestamp of the previous BUY advertisement update
              previous_update_timestamp = self.last_ads_update_time['BUY']

              # Check if a previous advertisement update timestamp exists and the configured delay has not elapsed
              if previous_update_timestamp and sec_deplay > time.time() - previous_update_timestamp:
                 # Stop processing while the advertisement update delay is still active
                 return False

              # Retrieve the advertisement details asynchronously
              ads_details = await self.get_ads_details(self.buy_ads_id)

              # Stop processing if the advertisement details could not be retrieved
              if not ads_details:
                 # Indicate that the operation failed
                 return False

              # Calculate the combined profit margin and Bybit trading fee percentage
              mergin = bybit_fee + self.mergin_percent

              # Store the current price of the advertisement
              current_ads_price = ads_details['price']

              # Store the last advertised quantity from the advertisement details
              last_quantity = ads_details['lastQuantity']

              # Set the action type based on the current advertisement status
              action_type = 'MODIFY' if ads_details['status'] == 10 else 'ACTIVE'

              # Calculate the BUY advertisement price after deducting the combined percentage from the SELL price
              calculated_buy_price = self.selling_price * (1 - (mergin / 100))

              # Format the calculated BUY advertisement price to two decimal places
              formatted_price = f"{calculated_buy_price:.2f}"

              # Check if the formatted price differs from the current price or the advertisement is inactive
              if formatted_price != current_ads_price or ads_details['status'] == 20:
                 # Update the advertisement quantity using the available transfer balance
                 if await self.update_ads_quantity(self.buy_ads_id, formatted_price, last_quantity, ads_details, action_type, buy_section=self.is_buy_ads_id_from_buyer_acc):
                    # Store the timestamp of the successful advertisement update
                    self.last_ads_update_time['BUY'] = time.time()

                    # Get the current Lagos date and time without microseconds or timezone offset
                    current_datetime = datetime.now(self.lagos_timezone).strftime("%Y-%m-%d %H:%M:%S")

                    # Construct the BUY advertisement update notification with the margin percentage, previous price, new price, and timestamp
                    buy_ads_update_info = f"{mergin:,.2f}% • {current_datetime} • {current_ads_price} => {formatted_price}"

                    # Replace the BUY advertisement placeholder with its update details
                    self.ads_display_info = self.ads_display_info.replace('{{BUY_INFO}}', buy_ads_update_info)

                    # Emit the updated advertisement information
                    self.emit_status_update('ads_update', self.ads_display_info)

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def auto_update_sell_ads(self, sec_deplay: int=30, min_fiat_amount: int=4_500):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Check if the advertisement ID is numeric and automatic advertisement updates are enabled
              if not self.sell_ads_id.isdigit() or not self.auto_update_ads:
                 # Stop processing if the advertisement ID is invalid or automatic updates are disabled
                 return False

              # Retrieve the timestamp of the previous SELL advertisement update
              previous_update_timestamp = self.last_ads_update_time['SELL']

              # Check if a previous advertisement update timestamp exists and the configured delay has not elapsed
              if previous_update_timestamp and sec_deplay > time.time() - previous_update_timestamp:
                 # Stop processing while the advertisement update delay is still active
                 return False

              # Check if the coin balance was retrieved successfully
              if not await self.get_coin_balance():
                 # Indicate that the operation failed
                 return False

              # Convert the available transfer balance to a floating-point quantity
              available_quantity = float(self.transfer_balance)

              # Calculate the available transfer balance converted to NGN at the current ad price
              equivalent_ngn = available_quantity * self.selling_price

              # Check if the equivalent NGN amount is below the configured minimum fiat amount
              if equivalent_ngn < min_fiat_amount:
                 # Indicate that the operation failed
                 return False

              # Retrieve the advertisement details asynchronously
              ads_details = await self.get_ads_details(self.sell_ads_id)

              # Stop processing if the advertisement details could not be retrieved
              if not ads_details:
                 # Indicate that the operation failed
                 return False

              # Store the remark configured for the SELL advertisement
              self.sell_ads_remark = ads_details['remark']

              # Check if the equivalent NGN amount is below the advertisement's minimum order amount
              if equivalent_ngn < float(ads_details['minAmount']):
                 # Stop processing when the equivalent amount does not meet the advertisement minimum
                 return False

              # Convert the ad's remaining quantity to a floating-point value
              last_quantity = float(ads_details['lastQuantity'])

              # Set the action type based on the current advertisement status
              action_type = 'MODIFY' if ads_details['status'] == 10 else 'ACTIVE'

              # Check if the quantity difference exceeds 0.5, the price has changed, or the ad is inactive
              if ads_details['status'] == 20 or abs(last_quantity - available_quantity) > 0.5 or ads_details['price'] != self.selling_price:
                 # Update the advertisement quantity using the available transfer balance
                 if await self.update_ads_quantity(self.sell_ads_id, self.selling_price, self.transfer_balance, ads_details, action_type):
                    # Store the timestamp of the successful advertisement update
                    self.last_ads_update_time['SELL'] = time.time()

                    # Get the current Lagos date and time without microseconds or timezone offset
                    current_datetime = datetime.now(self.lagos_timezone).strftime("%Y-%m-%d %H:%M:%S")

                    # Construct the SELL advertisement update message with the price, action, quantity change, and timestamp
                    sell_ads_update_info = f"{self.selling_price} • {action_type} • {current_datetime} • {last_quantity} => {available_quantity}"

                    # Replace the SELL advertisement placeholder with its update details
                    self.ads_display_info = self.ads_display_info.replace('{{SELL_INFO}}', sell_ads_update_info)

                    # Emit the updated advertisement information
                    self.emit_status_update('ads_update', self.ads_display_info)

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def update_ads_quantity(self, ads_id, ads_price, coin_quantity, ads_details, action_type, buy_section: bool=False, endpoint='/v5/p2p/item/update'):
            # Define a helper function to convert integer values in a dictionary to strings
            def helper(dictionary):
                # Iterate through each dictionary field and its value
                for key, value in dictionary.items():
                    # Check if the current value is an integer
                    if isinstance(value, (int, float)):
                       # Convert the integer value to a string
                       dictionary[key] = str(value)

                    # Check if the current value is a nested dictionary
                    elif isinstance(value, dict):
                         # Recursively process the nested dictionary
                         helper(value)

            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Extract the payment method IDs from the advertisement payment terms
              payment_ids = [value['id'] for value in ads_details['paymentTerms']]

              # Build the payload with the current advertisement details
              payload = {
                'id': ads_id,
                'price': ads_price,
                'paymentIds': payment_ids,
                'actionType': action_type,
                'quantity': coin_quantity,
                'remark': ads_details['remark'],
                'premium': ads_details['premium'],
                'priceType': ads_details['priceType'],
                'minAmount': ads_details['minAmount'],
                'maxAmount': ads_details['maxAmount'],
                'paymentPeriod': ads_details['paymentPeriod'],
                'tradingPreferenceSet': ads_details['tradingPreferenceSet']
              }

              # Convert integer values in the main payload to strings
              helper(payload)

              # Send the request and retrieve the API response
              response = await self.format_request(endpoint, payload, buy_section=buy_section)

              # Validate that the response is a non-empty dictionary
              if not response or not isinstance(response, dict):
                 # Halt execution when the request fails or returns an invalid response
                 raise RuntimeError("Oops, an error occurred... response must be a non-empty dictionary")

              # Check if the Bybit request was successful
              if not response.get('status'):
                 # Notify the user that the advertisement details update failed
                 self.emit_status_update("bybit", f"{func_name}: {response.get('respMsg')}")

                 # Stop processing because the advertisement details could not be updated
                 return False

              # Return True to indicate the advertisement details were updated successfully
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def get_ads_details(self, ads_id, endpoint='/v5/p2p/item/info'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Define the request payload using the advertisement ID
              payload = {"itemId": ads_id}

              # Send the request and retrieve the API response
              response = await self.format_request(endpoint, payload)

              # Validate that the response is a non-empty dictionary
              if not response or not isinstance(response, dict):
                 # Halt execution when the request fails or returns an invalid response
                 raise RuntimeError("Oops, an error occurred... response must be a non-empty dictionary")

              # Check if the Bybit request was successful
              if not response.get('status'):
                 # Notify the user about the failed advertisement details request
                 return self.emit_status_update("bybit", f"{func_name}: " + response.get("respMsg", "Failed to retrieve Ads Details"))

              # Return the advertisement data from the response
              return response.get('data')

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def handler_pending_orders(self, seller_release_code=20):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Fetch pending order details asynchronously
              response = await self.get_pending_orders()

              # Ensure pending_orders is a dictionary before accessing its contents
              if not response or not isinstance(response, dict):
                 # Skip this iteration if data is invalid or empty
                 return False

              # Store the list of pending orders returned by the API
              pending_orders = response['data']

              # Store the total number of pending orders returned by the API
              self.total_pending_orders = response['count']

              # Update the number of orders currently awaiting payment
              self.emit_status_update('total_pending_orders', self.total_pending_orders)

              # Remove completed orders from active tracking
              self.mark_completed_orders(pending_orders)

              # Check if there are no pending orders available
              if self.total_pending_orders <= 0:
                 # Skip this iteration when no pending orders are available
                 return False

              # Check if valid data exists for the seller release code and pending orders
              if self.valid_data_exists(seller_release_code, pending_orders):
                 # Notify that transaction records are being fetched
                 self.emit_status_update('system', 'Fetching Records')

                 # Fetch the latest credit transaction history from Gmail
                 await self.fetch_transaction_history()

                 # Notify that transaction record fetching has completed
                 self.emit_status_update('system', 'Fetch Complete')

              # Iterate through each order entry
              for data in pending_orders:
                  # Extract the unique order identifier
                  ID = data['id']

                  # Check if this order ID is not already being tracked
                  if ID not in self.sell_orders:
                     # Create a tracking entry for the order with its default state values
                     self.sell_orders[ID] = {
                       'display': {},
                       'receipt': {},
                       'flagged': False,
                       'has_paid': False,
                       'wrong_amount': {},
                       'verifying': False,
                       'completed': False,
                       'order_details': {},
                       'bot_messages': [],
                       'payment_details': {}
                     }

                  # Retrieve the tracked order record for the current order ID
                  order_payload = self.sell_orders[ID]

                  # Check if the order has already been resolved (released)
                  if order_payload['completed']:
                     # Skip further processing for this order
                     continue

                  # Initialize order_details container if it does not exist
                  if not order_payload['order_details']:
                     # Populate payload dictionary with relevant order fields
                     order_payload['order_details'] = {
                       'rate': data['price'],
                       'amount': data['amount'],
                       'timestamp': data['createDate'],
                       'buyer_uid': data['targetUserId'],
                       'buyer_name': data['buyerRealName'],
                       'buyer_mask_id': data['targetUserMaskId'],
                       'buyer_nick_name': data['targetNickName']
                     }

                  # Retrieve the order status code from the response data
                  order_status_code = data['status']

                  # Retrieve the order details for the current order
                  order_details = order_payload['order_details']

                  # Update unread message count for the current BUY order
                  order_details['unread_message_count'] = data['unreadMsgCount']

                  # Update order status message based on current status code
                  order_details['status_message'] = self.get_orders_status_message(order_status_code)

                  # Check if the order does not have a session ID
                  if "session_id" not in order_details:
                     # Set the session ID for the current order
                     if not await self.set_session_id(ID):
                        # Skip further processing for this order
                        continue

                  # Check if the chat messages are missing from the order payload
                  if "chat_box_messages" not in order_payload:
                     # Retrieve the chat messages associated with the specified order ID
                     await self.get_chat_messages(ID)

                  # Process only unflagged orders awaiting buyer payment
                  if order_payload['flagged']:
                     # Skip this iteration
                     continue

                  # Check if the order has not yet reached the seller release stage
                  if order_status_code != seller_release_code:
                     # Check if the welcome message has not already been sent
                     if not order_payload.get('welcome_msg') and await self.notify_counterparty(ID, welcome_msg=True):
                        # Mark the welcome message as sent for this order
                        order_payload['welcome_msg'] = True

                     # Skip this iteration
                     continue

                  # Set the payment timestamp when it has not already been recorded
                  if "payment_timestamp" not in order_details:
                     # Store the current timestamp in milliseconds
                     order_details['payment_timestamp'] = int(time.time() * 1_000)

                  # Ensure order payment details are available before proceeding
                  if order_payload['payment_details'] or await self.set_order_payment_details(ID):
                     # Check if no transactions are available
                     if not self.transaction_history:
                        # Update the P2P status to indicate that no credit transfer was detected
                        self.emit_status_update('palmpay', 'No credit record was detected')

                        # Skip this iteration
                        continue

                     # Create the coroutine for verifying the buyer's payment on the SELL order
                     coroutine = self.verify_buyer_payment(ID)

                     # Schedule the coroutine as an asynchronous task
                     async_tasks = asyncio.create_task(coroutine)

                     # Store the scheduled task in the instance's task collection
                     self.async_tasks.append(async_tasks)

              # Return success after completing the operation
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Disable execution loop to stop further processing
                   self.execution_loop = False

                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)

            finally:
              # Check if any asynchronous tasks are being tracked
              if self.async_tasks:
                 # Wait for all tracked asynchronous tasks to finish
                 await asyncio.gather(*self.async_tasks)

                 # Clear the list of tracked asynchronous tasks
                 self.async_tasks.clear()


      async def get_chat_messages(self, ID, max_fetched_msg: int=15, endpoint='/v5/p2p/chat/message/listpage_v1'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Initialize an empty set to store the extracted message contents
              message_store = set()

              # Retrieve the tracked SELL order record for the current order ID
              order_payload = self.sell_orders[ID]

              # Retrieve the masked session ID associated with the current Buy order
              user_mask_session_id = order_payload['order_details']['session_id']

              # Prepare the payload for retrieving chat messages
              payload = {
                "lastId": 0,
                "limit": max_fetched_msg,
                "sessionId": user_mask_session_id
              }

              # Send request through the unified Bybit request handler
              response = await self.format_request(endpoint, payload)

              # Validate response before continuing processing
              if not response or not response.get('status'):
                 # Retrieve the error message from the response
                 error_message = response.get("respMsg", "error occurred while sending chat message")

                 # Notify the external logger of the chat message failure
                 self.emit_status_update("bybit", f"{func_name}: {error_message}")

              # Extract the response payload from the API response
              response_payload = response['data']

              # Check if the response payload is empty or missing
              if not response_payload:
                 # Emit the API error message through the Nexora status channel
                 self.emit_status_update('bybit', f"{func_name}: EmptyResponseBody")

                 # Return False to indicate that the operation failed
                 return False

              # Iterate through the messages contained in the response payload
              for messages_dict in response_payload['messages']:
                  # Process only string messages that were not sent by the system
                  if messages_dict['contentType'] == 'str' and messages_dict['sendUserNickName'] != 'SYSTEM':
                     # Decode the JSON-formatted message content
                     loaded_message = json.loads(messages_dict['message'])

                     # Add the message to the message store
                     message_store.add(loaded_message['content'])

              # Store the collected chat box messages in the order's payment details
              order_payload['chat_box_messages'] = list(message_store)

              # Indicate that the message extraction was successful
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def verify_buyer_payment(self, ID, *, release_threshold: int=3, TRF_ID=None):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            # Retrieve the tracked order record for the current order ID
            order_payload = self.sell_orders[ID]

            try:
              # Retrieve the system information associated with the order
              order_display = order_payload['display']

              # Retrieve the order details for the current SELL order
              order_details = order_payload['order_details']

              # Retrieve the order amount from the order details
              order_amount = float(order_details['amount'])

              # Retrieve the buyer's name from the order details
              buyer_name = order_details['buyer_name']

              # Acquire the lock to prevent simultaneous verification of orders
              async with self.orders_asyncio_lock:
                    # Check if this order is already being verified
                    if order_payload['verifying']:
                       # Exit early when another process is already verifying this order
                       return False

                    # Mark the current order as being verified
                    order_payload['verifying'] = True

               # Check if the payment is verified and the assets have not yet been released
              if order_payload['has_paid'] and not order_payload.get('has_release_assets'):
                 # Attempt to release the assets and return if the operation succeeded
                 return bool(await self.release_assets(ID))

              # Acquire the shared transaction lock
              async with self.shared_transaction_dictionary_lock:
                    # Retrieve the highest-scoring transaction result for the current order
                    top_scored_result = await self.select_top_scored_transaction(ID)

                    # Check if a valid top-scoring transaction was found
                    if not top_scored_result:
                       # Stop processing if no suitable transaction was found
                       return False

              # Extract the best-matched transaction record and its validation status
              best_match_record, valid_TRF = top_scored_result

              # Check if a matching transaction was found
              if not best_match_record:
                 # Check if any valid transaction was found and only one order is pending
                 if valid_TRF and self.total_pending_orders == 1:
                    # Alert the counterparty about a potential third-party payment
                    await self.notify_counterparty(ID, third_party=True)

                 else:
                    # Notify the counterparty that their payment has not been detected
                    await self.notify_counterparty(ID, no_matched_trf=True)

                 # Stop processing because no matching payment was found
                 return False

              # Retrieve the transaction ID from the matched transaction record
              TRF_ID = best_match_record['ID']

              # Retrieve the transaction sender's name
              TRF_name = best_match_record['name']

              # Retrieve the transaction amount
              TRF_amount = float(best_match_record['amount'])

              # Retrieve the matching scores for the selected transaction
              score_result = best_match_record['matching_scores']

              # Retrieve the matched bank name from the transaction record
              TRF_bank_name = best_match_record['bank'] or 'Bank Transfer'

              # ============================================================
              # Check if the transaction name does not match the expected name
              # Allow name mismatches only when there is exactly one pending order to prevent releasing funds to the wrong buyer
              # ============================================================
              if score_result['name_score'] == 1 and self.total_pending_orders != 1:
                 # Store the corresponding verification flags
                 mismatch_name = score_result['name_score']

                 # Notify the counterparty about the name mismatch or third-party payment
                 await self.notify_counterparty(ID, mismatch_name=mismatch_name)

                 # Stop processing until the transaction is resolved
                 return False

              # Check if the transaction name matching score is zero
              if not score_result['name_score']:
                 # Notify the counterparty that their payment has not been detected
                 await self.notify_counterparty(ID, payment_not_detected=True)

                 # Stop processing because no matching payment was found
                 return False

              # Check if the matched transaction has been completed successfully
              if best_match_record['status'] != 'Successful':
                 # Notify the counterparty that the transfer has not been completed
                 await self.notify_counterparty(ID, uncompleted_trf=True, message=best_match_record['status'])

                 # Stop processing and indicate failure
                 return False

              # Check if the amount score is zero and if the transaction represents an overpayment
              invalid_amount, over_pay = not score_result['amount_score'], score_result['amount_score'] == 1

              # Check if the transaction amount matching score indicates an overpayment or an invalid amount
              if over_pay or invalid_amount:
                 # Check if the transaction amount matching score is zero
                 if invalid_amount:
                    # Store the transaction details using the transaction ID as the key
                    order_payload['wrong_amount'][TRF_ID] = {
                      # Store the name associated with the transaction
                      'name': TRF_name,

                      # Store the amount received in the transaction
                      'amount': TRF_amount
                    }

                 # Retrieve the previously calculated combined transaction amount, if available
                 total_combined_amount = order_payload.get('wrong_amount', {}).get('total_combined_amount')

                 # Use the combined transaction amount if it is truthy; otherwise retain the original transfer amount
                 TRF_amount = total_combined_amount or TRF_amount

                 # Check if the transaction amount matching score indicates an overpayment
                 if over_pay:
                    # Calculate the excess amount paid by subtracting the order amount from the received amount
                    excess_amount = TRF_amount - order_amount

                    # Check if the excess amount meets the minimum spendable amount
                    if excess_amount >= self.min_spendable_amount:
                       # Notify the counterparty about the excess payment received
                       await self.notify_counterparty(ID, over_pay=True, message=f"₦{excess_amount:,.2f}")

                 else:
                    # Calculate the outstanding amount using the combined amount or the current transaction amount
                    remaining_amount = order_amount - TRF_amount

                    # Format the received amount, expected order amount, and outstanding balance for the error message
                    error_message = f"• Received: ₦{TRF_amount:,.2f}\n\n• Expected: ₦{order_amount:,.2f}\n\nKindly send the remaining balance of ₦{remaining_amount:,.2f}"

                    # Notify the counterparty about the incorrect payment amount
                    await self.notify_counterparty(ID, wrong_amount=True, message=error_message)

                    # Stop processing until the payment amount issue is resolved
                    return False

              # Proceed if the matching score meets the required release threshold
              if score_result['total_score'] >= release_threshold:
                 # Mark the payment as successfully verified
                 order_payload['has_paid'] = True

                 # Store the verified transaction receipt for the order
                 order_payload['receipt'] = best_match_record

                 # Attempt to release assets for the given transaction
                 return await self.release_assets(ID)

              # Handle case where matching criteria is not satisfied
              else:
                 # Trigger support contact workflow for this order
                 await self.notify_counterparty(ID, bad_score=True)

                 # Mark the order as flagged to prevent duplicate validation failure logs
                 order_payload['flagged'] = True

                 # Stop further execution since the order is already settled
                 return False

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)

            # Ensure verification flag is reset regardless of outcome
            finally:
                # Mark verification process as completed
                order_payload['verifying'] = False

                # Check if this transaction was committed to this order's receipt
                if TRF_ID and order_payload['receipt'].get('ID') != TRF_ID:
                   # Release the reservation if verification did not commit the receipt
                   self.reserved_transaction_ids.discard(TRF_ID)


      async def release_assets(self, ID, endpoint='/v5/p2p/order/finish'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Retrieve the tracked SELL order record for the current order ID
              order_payload = self.sell_orders[ID]

              # Check if the order is flagged or automatic release is disabled
              if order_payload['flagged'] or not self.auto_release:
                 # Stop processing the order
                 return False

              # Prepare request payload with order ID
              payload = {'orderId': ID}

              # Send request through the unified Bybit request handler
              response = await self.format_request(endpoint, payload)

              # Validate response before continuing processing
              if not response or not isinstance(response, dict):
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError(f"Oops, an error occurred... response must be a non-empty dictionary")

              # Check if the Bybit request was successful
              if not response.get('status'):
                 # Set the error message for the failed asset release
                 error_msg = f"Failed to release coin • {ID}"

                 # Halt execution if the assets could not be released
                 raise RuntimeError(f"{error_msg}: {response.get('respMsg')}")

              # Mark the order as having released its assets
              order_payload['has_release_assets'] = True

              # Retrieve the order details for the current SELL order
              order_details = order_payload['order_details']

              # Retrieve the buyer's name from the order details
              buyer_name = order_details['buyer_name']

              # Retrieve the verified payment receipt for the current SELL order
              receipt = order_payload['receipt']

              # Retrieve the previously calculated combined transaction amount, if available
              total_combined_amount = order_payload.get('wrong_amount', {}).get('total_combined_amount')

              # Use the combined transaction amount if available; otherwise, convert the receipt amount to a float
              TRF_amount = total_combined_amount or float(receipt['amount'])

              # Create and sort the receipt display sections by string length
              display_sections = sorted([
                # Format the recipient bank name
                f"• {receipt['bank']}",

                # Format the transaction amount with the naira symbol and thousand separators
                f"• ₦{TRF_amount:,.2f}",

                # Format the recipient account number
                f"• {receipt['account_number']}"
              ], key=len)

              # Construct the payment confirmation message by joining the formatted receipt details
              receipt_message = "Payment Confirmed:\n" + "\n".join(display_sections)

              # Append the recipient name to the complete receipt message
              full_receipt_message = f"{receipt_message}\n• {receipt['name']}"

              # Set the standard payment confirmation message with receipt details
              order_payload['confirmation_message'] = full_receipt_message

              # Forward the formatted payment confirmation to the external logger
              self.emit_status_update("nexora", f"{full_receipt_message}\n\nORDER-ID - {ID}")

              # Emit the buyer name and formatted order amount as the latest order details
              self.emit_status_update('recent_order', f"{buyer_name} • ₦{TRF_amount} • {ID}")

              # Notify the counterparty that the payment has been confirmed
              await self.notify_counterparty(ID, success_msg=True, message=receipt_message)

              # Return True, indicatiing assets release
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      def compare_name(self, name_x, name_y):
          # Normalize both names before comparing them
          name_x, name_y = self.name_normalizing(name_x), self.name_normalizing(name_y)

          # Split both names into sets of unique components
          component_x, component_y = set(name_x.split()), set(name_y.split())

          # Count the unique name components shared by both names
          score = len(component_x & component_y)

          # Increase the score when exactly one component matches and one name contains only one component
          if score == 1 and min(len(component_x), len(component_y)) == 1:
             # Add an extra point for the single-component name match
             score += 1

          # Return the number of matching name components
          return score


      async def score_transaction_data(self, ID, TRF_ID, transaction_receipt, combined_amount: float=0.0, max_ngn_margin: int=2, total_combined_amount: float=0.0):
            # Retrieve the tracked order record for the current order ID
            order_payload = self.sell_orders[ID]

            # Retrieve the order details from the order payload
            order_details = order_payload['order_details']

            # Extract the payment details from the order payload
            payment_details = order_payload['payment_details']

            # Extract the transaction name
            TRF_name = transaction_receipt['name']

            # Normalize the buyer's full name for consistent comparison
            buyer_name = order_details['buyer_name']

            # Extract the order amount
            order_amount = float(order_details['amount'])

            # Extract the transaction amount
            TRF_amount = float(transaction_receipt['amount'])

            # Initialize the scoring results for the transaction
            scoring_results = {'name_score': 0, 'amount_score': 0}

            # Compare the buyer's name with the transaction name or receipt remark and calculate the matching score
            scoring_results['name_score'] = self.compare_name(buyer_name, TRF_name) or self.compare_name(buyer_name, transaction_receipt.get('remark', ''))

            # Check if the name matching score is zero
            if not scoring_results['name_score']:
               # Retrieve the payment remark from the payment details
               order_remark = payment_details.get('remark')

               # Check if the payment remark exists and differs from the configured SELL advertisement remark
               if order_remark and self.sell_ads_remark != order_remark:
                  # Compare the payment remark with the transaction sender's name
                  scoring_results['name_score'] = self.compare_name(order_remark, TRF_name)

               # Check if the name matching score is still zero
               if not scoring_results['name_score']:
                  # Retrieve the chat messages associated with the payment
                  chat_messages = order_payload.get('chat_box_messages')

                  # Check if any chat messages are available
                  if chat_messages:
                     # Calculate the name similarity score for each chat message against the transaction sender's name
                     all_scores = [self.compare_name(message, TRF_name) for message in chat_messages]

                     # Store the highest name similarity score across all chat messages
                     scoring_results['name_score'] = max(all_scores, default=0)

            # Check if previously recorded incorrect transaction amounts exist
            if order_payload['wrong_amount']:
               # Iterate through each transaction ID and its recorded transaction details
               for ID, value in order_payload.get('wrong_amount').items():
                   # Skip processing when the current ID is the total combined amount field
                   if ID != "total_combined_amount":
                      # Check if the transaction is different from the stored transaction and belongs to the same payer
                      if ID != TRF_ID and self.name_normalizing(TRF_name) == self.name_normalizing(value['name']):
                         # Add the previous transaction amount to the current transaction amount
                         combined_amount += float(value['amount'])

               # Check if any previous transaction amounts were combined
               if combined_amount:
                  # Store the transaction details using the transaction ID as the key
                  order_payload['wrong_amount'][TRF_ID] = {
                    # Store the name associated with the transaction
                    'name': TRF_name,

                    # Store the amount received in the transaction
                    'amount': TRF_amount
                  }

                  # Calculate the combined amount of the current and previously recorded transactions
                  total_combined_amount = TRF_amount + combined_amount

                  # Store the combined transaction amount in the order payload
                  order_payload['wrong_amount']['total_combined_amount'] = total_combined_amount

            # Check if either the individual transaction amount or the combined transaction amount exactly matches the order amount
            if TRF_amount == order_amount or total_combined_amount == order_amount:
               # Assign the highest amount matching score
               scoring_results['amount_score'] = 3

            # Check if either amount is within the permitted NGN margin of the order amount
            elif abs(TRF_amount - order_amount) <= max_ngn_margin or abs(total_combined_amount - order_amount) <= max_ngn_margin:
                 # Assign a partial amount matching score
                 scoring_results['amount_score'] = 2

            # Check if either amount exceeds the order amount
            elif TRF_amount > order_amount or total_combined_amount > order_amount:
                 # Assign a lower amount matching score
                 scoring_results['amount_score'] = 1

            # Calculate the total score from all individual score components
            scoring_results['total_score'] = sum(scoring_results.values())

            # Return the completed transaction score dictionary
            return scoring_results


      async def select_top_scored_transaction(self, ID, valid_TRF: int=0, milli_sec_15_min_window: int=900_000):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Initialize a set to track transaction IDs that have already been processed
              seen_transaction_ids = set()

              # Initialize the highest transaction score and the matching transaction record
              best_score, best_match = -1, None

              # Select the tracked order record
              order_payload = self.sell_orders[ID]

              # Initialize the transaction history and allowed payment time tolerance in milliseconds
              account_history, time_tolerance = [], 60_000

              # Retrieve the order details for the current order
              order_details = order_payload['order_details']

              # Iterate through each transaction entry in the account history
              for record in self.transaction_history:
                  # Retrieve the transaction ID from the transaction receipt
                  TRF_ID = record.get("orderNo") or record.get("orderId")

                  # Check if the transaction ID has already been processed
                  if TRF_ID in seen_transaction_ids:
                     # Skip duplicate transaction records
                     continue

                  # Mark the transaction ID as processed
                  seen_transaction_ids.add(TRF_ID)

                  # Retrieve cached transaction details using the transfer ID, defaulting to an empty dictionary
                  cash_in_details = self.transfer_order_details.get(TRF_ID, {})

                  # Check if the details are missing or the cached transaction was not successful
                  if not cash_in_details or cash_in_details['status'] != "Successful":
                     # Retrieve the method previously used to query the transaction details
                     query_method = cash_in_details.get('query_method')

                     # Check if the transfer-order query has not been attempted or was used previously
                     if not query_method or query_method == 1:
                        # Query the transfer order details using the transfer ID
                        cash_in_details = await self.query_transfer_order_detail(TRF_ID)

                        # Check if the transfer-order query returned transaction details
                        if cash_in_details:
                           # Record that the transfer-order query method was used
                           cash_in_details['query_method'] = 1

                        # Check if the cash-in transaction details are unavailable
                        elif cash_in_details is None:
                             # Stop processing and return None when no transaction details are available
                             return None

                     # Check if the query returned no details or the cash-in query method was used previously
                     if not cash_in_details or query_method == 2:
                        # Query the cash-in order details using the transfer ID and transaction type
                        cash_in_details = await self.query_cash_in_order_detail(TRF_ID, record["transType"])

                        # Check if the cash-in query returned transaction details
                        if cash_in_details:
                           # Record that the cash-in query method was used
                           cash_in_details['query_method'] = 2

                        # Check if the cash-in transaction details are unavailable
                        elif cash_in_details is None:
                             # Stop processing and return None when no transaction details are available
                             return None

                     # Check if the transaction details were retrieved successfully
                     if not cash_in_details:
                        # Skip the current transaction if its details are unavailable
                        continue

                     # Store the transfer ID in the transaction details
                     cash_in_details['ID'] = TRF_ID

                     # Cache the retrieved transaction details using the transfer ID
                     self.transfer_order_details[TRF_ID] = cash_in_details

                  # Retrieve the payment timestamp in milliseconds
                  credit_timestamp = cash_in_details['timestamp']

                  # Extract the order creation timestamp
                  order_creation_timestamp = int(order_details['timestamp'])

                  # Check if the transaction timestamp falls outside the allowed window around the order creation time
                  if not (order_creation_timestamp - time_tolerance < credit_timestamp <= order_creation_timestamp + milli_sec_15_min_window):
                     # Skip transactions that occurred outside the permitted time range
                     continue

                  # Check if the transaction ID is already reserved or exists in an active sell order
                  if TRF_ID in self.reserved_transaction_ids or any(data['receipt'].get('ID') == TRF_ID for data in self.sell_orders.values()):
                     # Skip processing if a matching transaction ID is already found
                     continue

                  # Increment the count of valid transactions
                  valid_TRF += 1

                  # Create an independent copy of the cached transaction receipt
                  copy_of_receipt = cash_in_details.copy()

                  # Store the matching scores with the copied transaction receipt
                  copy_of_receipt['matching_scores'] = await self.score_transaction_data(ID, TRF_ID, copy_of_receipt)

                  # Add the transaction receipt to the validated account history
                  account_history.append(copy_of_receipt)

              # Evaluate each transaction in the account history
              for record in account_history:
                  # Retrieve the total matching score for the current transaction
                  TRF_score = record['matching_scores']['total_score']

                  # Check if the current transaction has a higher score than the best score found so far
                  if TRF_score > best_score:
                     # Update the highest matching score and store its corresponding transaction record
                     best_score, best_match = TRF_score, record

              # Check if a matching transaction was found
              if best_match:
                 # Reserve the transaction ID to prevent it from being matched again
                 self.reserved_transaction_ids.add(best_match['ID'])

                 # Return the best-matched transaction record and valid transactions count
                 return best_match, valid_TRF

              # Indicate that no matching transaction was found
              return False

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def get_order_details(self, ID, endpoint='/v5/p2p/order/info'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Prepare request payload with order ID
              payload = {'orderId': ID}

              # Send request through the unified Bybit request handler
              response = await self.format_request(endpoint, payload)

              # Validate response before continuing processing
              if not response or not isinstance(response, dict):
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError("Oops, an error occurred: response must be a non-empty dictionary")

              # Check if Bybit request was successful
              if response.get('status'):
                 # Extract response payload from successful request
                 return response.get('data')

              # Halt execution if request failed
              self.emit_status_update('bybit', f"{func_name}: {response.get('respMsg')}")

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)

            # Indicate failure
            return {}


      async def set_order_payment_details(self, ID):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Select the tracked order record
              order_payload = self.sell_orders[ID]

              # Retrieve the detailed order information for the current order
              retrieve_detailed = await self.get_order_details(ID)

              # Verify that the order details were retrieved successfully
              if not retrieve_detailed or not isinstance(retrieve_detailed, dict):
                 # Notify that the order details could not be retrieved
                 self.emit_status_update('nexora', f'[{ID}]: Failed to fetch order details')

                 # Exit early when order details cannot be retrieved
                 return False

              # Assign the item ID from order details to the corresponding payload entry
              order_payload['item_id'] = retrieve_detailed['itemId']

              # Extract the first available payment term from the order details
              payment_terms = retrieve_detailed['paymentTermList'][0]

              # Store relevant order details in payload
              details = {
                'payment_id': payment_terms['id'],
                'remark': retrieve_detailed['remark'],
                'bank_name': payment_terms['bankName'],
                'last_name': payment_terms["lastName"],
                'full_name': payment_terms['realName'],
                'phone_number': payment_terms['mobile'],
                'first_name': payment_terms["firstName"],
                'branch_name': payment_terms['branchName'],
                'payment_type': payment_terms['paymentType'],
                'account_number': payment_terms['accountNo'],
                'business_name': payment_terms['businessName'],
                'payment_info_1': payment_terms['paymentExt1'],
                'payment_info_2': payment_terms['paymentExt2'],
                'payment_info_3': payment_terms['paymentExt3'],
                'payment_info_4': payment_terms['paymentExt4'],
                'payment_info_5': payment_terms['paymentExt5'],
                'payment_info_6': payment_terms['paymentExt6'],
                'card_number': payment_terms['debitCardNumber'],
                'second_last_name': payment_terms["secondLastName"]
              }

              # Iterate through each payment detail and its value
              for key, value in details.items():
                  # Store only payment details with non-empty values
                  if value:
                     # Update the corresponding payment detail in the order payload
                     order_payload['payment_details'][key] = value

              # Indicate successful extraction and storage of order info
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def set_session_id(self, ID, endpoint='/v5/p2p/chat/session/getSessionId'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Retrieve the order details for the current order
              order_details = self.sell_orders[ID]['order_details']

              # Retrieve the seller's mask ID from the order details
              counterparty_mask_id = order_details['buyer_mask_id']

              # Build the request payload using the counterparty's mask ID
              payload = {"userMaskId": counterparty_mask_id}

              # Send request through the unified Bybit request handler
              response = await self.format_request(endpoint, payload)

              # Validate response before continuing processing
              if not response:
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError("Oops, an error occurred: Empty response from bybit API")

              # Check if Bybit request was successful
              if response.get('status'):
                 # Request chat messages for the specified order with pagination size
                 payload = response.get('data')

                 # Verify that the API response is a dictionary before extracting the session ID
                 if isinstance(payload, dict):
                    # Store the retrieved session ID in the order details
                    order_details['session_id'] = payload['sessionId']

                    # Return success after storing the session ID
                    return True

              # Notify the status monitor that the session ID could not be retrieved
              self.emit_status_update('nexora', f'[{ID}]: Failed to set session ID')

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      def valid_data_exists(self, status_code, pending_orders):
          # Iterate through all pending orders
          for order in pending_orders:
              # Extract the order ID
              ID = order['id']

              # Check if the order matches the target status
              if order['status'] == status_code:
                 # Ensure the order has not already been completed
                 if not self.sell_orders.get(ID, {}).get('completed'):
                    # Return success once a valid order is found
                    return True


      async def display_pending_orders(self, delay: int=1):
            # Continuously monitor and display pending orders
            while self.execution_loop:
                  # Wait before refreshing the pending orders display
                  await asyncio.sleep(delay)

                  # Reset the orders display for the current iteration
                  order_display = {}

                  # Iterate through all tracked SELL orders
                  for ID, data in self.sell_orders.items():
                      # Skip orders that have already been completed
                      if data.get('completed'):
                         continue

                      # Retrieve the current SELL order details
                      order_details = data['order_details']

                      # Retrieve the order creation timestamp from the order payload
                      order_timestamp = order_details['timestamp']

                      # Convert the order creation timestamp from milliseconds to a Lagos timezone-aware datetime
                      order_date = datetime.fromtimestamp(int(order_timestamp) / 1_000, tz=self.lagos_timezone).strftime("%Y-%m-%d %H:%M:%S")

                      # Store the current BUY order information for display
                      order_display[ID] = {
                        "Date": order_date,
                        "Flagged": data['flagged'],
                        "Rate": order_details['rate'],
                        "Amount": order_details['amount'],
                        "Status": order_details['status_message'],
                        "Real Name": order_details['buyer_name'],
                        "Nick Name": order_details['buyer_nick_name'],
                        "Unread Messages": order_details['unread_message_count'],
                        "Information": data['display']
                      }

                  # Update the status display with the pending BUY order information
                  self.emit_status_update('pending_orders', json.dumps(order_display, indent=2, ensure_ascii=False))


      async def get_pending_orders(self, pages: int=1, rows: int=15, endpoint="/v5/p2p/order/pending/simplifyList"):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Map trading signal to API side format (1 = sell)
              side_integer = 1

              # Build request payload for Bybit API pagination query
              request_payload = {
                "size": rows,
                "page": pages,
                "side": side_integer
              }

              # Update the status display to indicate that pending orders are being updated
              self.emit_status_update("total_pending_orders", "updating...")

              # Send request through unified Bybit request handler
              response = await self.format_request(endpoint, request_payload)

              # Validate response before continuing processing
              if not response or not isinstance(response, dict):
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError("response must be a non-empty dictionary")

              # Extract the response data payload
              response_data = response.get('data')

              # Check if Bybit request was successful
              if response.get('status') and response_data:
                 # Return structured data containing count and order items
                 return {'count': response_data.get('count'), 'data': response_data.get('items')}

              # Notify external logger of order retrieval failure
              self.emit_status_update("total_pending_orders", f"error: {response.get('respMsg')}")

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      def get_orders_status_message(self, status_integer):
          # Map status codes to human-readable messages
          human_readable_messages = {
            5: 'System is waiting for blockchain confirmation',
            10: 'Waiting for buyer to make payments',
            20: 'Waiting for you to release asserts',
            30: 'One party opened a dispute (appealing!)',
            90: 'Buyer hasn’t chosen crypto/token Yet',
            100: 'Someone disagreed with an appeal outcome',
            110: 'Appeal exists, waiting for response from a party'
          }

          # Return corresponding message for provided status code
          return human_readable_messages.get(status_integer, 'unknown status')


      def name_normalizing(self, name, space=" "):
          # Convert the name to a string, remove surrounding whitespace, and convert it to uppercase
          string = str(name).strip().upper()

          # Iterate through each character in the string
          for value in string:
              # Check if the character is not an alphabetic character
              if value != space and not value.isalpha():
                 # Remove the non-alphabetic character from the string
                 string = string.replace(value, space)

          # Return the cleaned name after removing non-alphabetic characters
          return string.strip()


      def mark_completed_orders(self, pending_orders):
          # Build a set of IDs for orders that are currently pending
          pending_order_ids = {order['id'] for order in pending_orders}

          # Iterate through all tracked orders
          for ID in self.sell_orders:
              # Check if the order is no longer pending
              if ID not in pending_order_ids:
                 # Mark the order as completed
                 self.sell_orders[ID]['completed'] = True


      async def close_sesson(self):
            # Close the aiohttp session if it is still open
            if self.aiohttp_session and not self.aiohttp_session.closed:
               # Close the active aiohttp session
               await self.aiohttp_session.close()

            # Clear the session reference
            self.aiohttp_session = None

            # Open the Nexora response storage file in write mode
            with open('storage/nexora_reponse.json', 'w') as file:
                 # Serialize all stored responses to JSON with two-space indentation
                 json.dump(self.all_reponses, file, indent=2, ensure_ascii=False)


      def save_orders(self, path='storage/orders.json'):
          # Open the file in write mode for storing the current orders
          with open(path, 'w') as file:
               # Serialize the orders dictionary as formatted JSON
               json.dump(self.sell_orders, file, indent=2, ensure_ascii=False)


      async def mount_user_configuration(self):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Generate the authentication headers for the outgoing request
              headers = self.GEN_SIGN_HEADER()

              # Construct the request payload to retrieve configuration data
              reqBody = {'get': True}

              # Send a POST request to the Fly.io endpoint to retrieve the configuration data
              response = await self.main_request_handler('POST', headers, self.UnifiedConfiguration, json_payload=reqBody, nexora_request=True)

              # Validate response before continuing processing
              if not response or not isinstance(response, dict):
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError("response must be a non-empty dictionary")

              # Check if the Nexora request indicates an unsuccessful operation
              if not response.get('status') or not response.get('data'):
                 # Raise the API response message or a default configuration retrieval error
                 raise RuntimeError(response.get("respMsg") or "Failed To Fetch Configuration")

              # Retrieve the data payload from the response
              payload = response['data']

              # Enable automatic selling of assets when conditions are satisfied
              self.auto_release = payload['auto_release']

              # Set if automatic advertisement updates are enabled
              self.auto_update_ads = payload['auto_update_ads']

              # Enable automatic withdrawals
              self.auto_withdraw_coins = payload['auto_coin_withdrawal']

              # Retrieve the SELL and BUY section configurations
              sell_config, buy_config = payload['SELL_SECTION'], payload['BUY_SECTION']

              # Store the configured SELL advertisement price
              self.selling_price = sell_config['price']

              # Store the Bybit advertisement ID
              self.sell_ads_id = str(sell_config['ads_id'])

              # Store the configured Bybit user ID
              self.user_account_uid = str(sell_config['uid'])

              # Store the configured profit margin percentage
              self.mergin_percent = sell_config['mergin_percent']

              # Store whether the buyer account has an ads ID
              self.is_buy_ads_id_from_buyer_acc = bool(buy_config['ads_id'])

              # Store the configured BUY advertisement ID, falling back to the SELL configuration if unavailable
              self.buy_ads_id = str(buy_config['ads_id'] or sell_config['buy_ads_id'])

              # Store the BUY account API credentials
              self.buy_api_key, self.buy_api_secret = buy_config['api_key'], buy_config['api_secret']

              # Store the SELL account API credentials
              self.sell_api_key, self.sell_api_secret = sell_config['api_key'], sell_config['api_secret']

              # Indicate that the configuration update completed successfully
              return True

            # Catch and handle any exception raised during execution
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def create_aiohttp_session(self, timeout: int=30):
            # Create shared HTTP client session
            return aiohttp.ClientSession(
              # Configure request timeout settings
              timeout=aiohttp.ClientTimeout(
                # Maximum request duration (seconds)
                total=timeout
              )
            )


      def mount_support_message(self):
          # Compose a support message shown when the order requires manual review
          support_message = "Kindly contact the admin using the details above or wait for a manual order review."

          # Define standard bot messages for user communication
          self.automated_messages = {
            # Notify the user when a potential third-party payment is detected
            10: f"Potential third-party payment detected.\n\nPlease drop your payment receipts and {support_message}",

            # Notify the user when the payment amount does not match the order amount
            20: "Oops, I think you sent the wrong amount\n\n{{INFO}}",

            # Notify the user when the payment cannot currently be verified
            30: f"I'm currently unable to verify your payment\n\n{support_message}",

            # Notify the user when payment has not yet been detected
            40: f"Payment not detected yet.\n\nRe-confirm the transfer is complete and your payment name matches your Bybit name\n\n{support_message}",

            # Notify the user when no matching payment transaction was found
            50: "No matching payment was found currently.\n\nPlease allow some time for the transaction to reflect",

            # Notify the user when the beneficiary name does not match
            60: f"Payment account name does not match your verified Bybit name.\n\n{support_message}",

            # Confirm the order and provide payment instructions
            70: "Hello {{INFO}}, I’m Active\n\nThe bank name is PalmPay\n\nKindly proceed with payment",

            # Notify the user when the payment transaction is pending, processing, reversed, or failed
            80: "Your payment status is currently '{{INFO}}' and has not been successfully completed.\n\nPlease note that the payment is not yet confirmed.",

            # Notify the user when the payment amount exceeds the required order amount
            90: "You have sent more than the required amount (Overpaid {{INFO}}). To request a refund of the excess payment, kindly contact the admin using the contact details provided in the Terms & Conditions."
          }


      def emit_status_update(self, key, value):
          # Retrieve the name of the current function
          func_name = inspect.currentframe().f_code.co_name

          try:
            # Update the stored value for the given key in the display manager
            self.display.update_table_display(key, value)

            # Refresh the live display with the latest table data
            self.live_display.update(self.display.generate_table())

          # Catch any exception that occurs within the try block
          except Exception as error:
                 # Print the formatted error prefix along with detailed exception information
                 self.format_print(error, func_name)


      async def get_coin_balance(self, buy_section: bool=False, endpoint='/v5/asset/transfer/query-account-coins-balance'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Define the request payload for the USDT funding account
              payload = {
                "coin": "USDT",
                "accountType": "FUND"
              }

              # Send the request and retrieve the API response
              response = await self.format_request(endpoint, payload, method='GET', buy_section=buy_section)

              # Validate response before continuing processing
              if not response or not isinstance(response, dict):
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError(f"Oops, an error occurred... response must be a non-empty dictionary")

              # Check if the coin balance request was unsuccessful
              if not response.get('status'):
                 # Check if the buy section is missing or empty
                 if not buy_section:
                    # Notify listeners that the wallet balance could not be retrieved
                    self.emit_status_update('wallet_balance', -1)

                    # Notify listeners that the transferable balance could not be retrieved
                    self.emit_status_update('transfer_balance', -1)

                 # Retrieve the error message from the response, using a default if unavailable
                 error_message = response.get("respMsg", "error occurred while fetching coin balance")

                 # Determine the trading side based on if the buy section is available
                 side = 'BUY' if buy_section else 'SELL'

                 # Notify listeners of the Bybit API error, including the trading side
                 self.emit_status_update('bybit', f"{side}: {error_message}")

                 # Stop processing because the coin balance could not be retrieved
                 return False

              # Retrieve the first balance record from the API response
              array_object = response["data"]["balance"][0]

              # Extract the wallet and transferable balances from the balance record
              wallet, transferable = array_object["walletBalance"], array_object["transferBalance"]

              if buy_section:
                 # Return both balances when processing the BUY section
                 return wallet, transferable

              # Store the wallet balance from the balance record
              self.wallet_balance = wallet

              # Store the transferable balance from the balance record
              self.transfer_balance = transferable

              # Notify the current wallet balance
              self.emit_status_update('wallet_balance', self.wallet_balance)

              # Notify the current transferable balance
              self.emit_status_update('transfer_balance', self.transfer_balance)

              # Return True to indicate the balance information was retrieved successfully
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      async def auto_withdraw(self):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Check if automatic withdrawals are disabled
              if not self.auto_withdraw_coins:
                 # Stop processing if automatic withdrawals are disabled
                 return False

              # Retrieve the current coin balance before processing the transfer
              response = await self.get_coin_balance(buy_section=True)

              # Stop processing when the coin balance could not be retrieved
              if not response:
                 return False

              # Extract the total and transferable balances from the response
              total_balance, transfer_balance = response

              # Check if the available transfer balance is at least 1 USDT
              if float(transfer_balance) >= 1:
                 # Withdraw the available assets to the configured destination
                 if await self.withdraw_asserts(transfer_balance):
                    # Notify Nexora that the available USDT was withdrawn successfully
                    self.emit_status_update("nexora", f"{transfer_balance} USDT withdrawn successfully • {self.user_account_uid}")

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                    self.format_print(error, func_name)


      async def withdraw_asserts(self, balance, endpoint='/v5/asset/withdraw/create'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Generate the current timestamp in milliseconds
              current_timestamp = int(time.time() * 1_000)

              # Build the payload for the USDT transfer request
              payload = {
                "coin": "USDT",
                "forceChain": 2,
                "amount": balance,
                "accountType": "FUND",
                "address": self.user_account_uid,
                "timestamp": current_timestamp
              }

              # Send the request and retrieve the API response
              response = await self.format_request(endpoint, payload, buy_section=True)

              # Validate response before continuing processing
              if not response or not isinstance(response, dict):
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError(f"Oops, an error occurred... response must be a non-empty dictionary")

              # Check if the request was unsuccessful
              if not response.get('status'):
                 # Retrieve the error message from the response
                 error_message = response.get("respMsg", "error occurred while withdrawing balance")

                 # Notify the external logger of the withdrawal failure
                 self.emit_status_update("bybit", f"{func_name}: {error_message}")

                 # Stop processing after the withdrawal request fails
                 return False

              # Return True to indicate the withdrawal request was successful
              return True

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                    self.format_print(error, func_name)


      async def format_request(self, endpoint, payload, method: str='POST', recv_window="5000", content_type: str="json", buy_section: bool=False):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Encode the payload according to the request method and content type
              if method.upper() == "GET":
                 # Convert the payload into URL-encoded query parameters
                 payload = urlencode(payload)

              elif content_type == "json":
                   # Serialize the payload into a compact JSON string
                   payload = json.dumps(payload, separators=(',', ':'))

              elif content_type.startswith("multipart/form-data"):
                   # Keep the multipart body in its raw byte format for signing
                   if not isinstance(payload, bytes):
                      # Reject multipart payloads that are not provided as bytes
                      raise TypeError("Multipart payload must be bytes.")

              # Generate current timestamp in milliseconds
              timestamp = str(int(time.time() * 1000))

              # Check if the BUY account section is being processed
              if buy_section:
                 # Select the BUY account API credentials
                 api_key, api_secret = self.buy_api_key, self.buy_api_secret

              else:
                 # Select the SELL account API credentials
                 api_key, api_secret = self.sell_api_key, self.sell_api_secret

              # Convert the request payload to the format required for HMAC signing
              if isinstance(payload, bytes):
                 # Encode the signature parameters and append the byte payload
                 signature_payload = (timestamp + api_key + recv_window).encode("utf-8") + payload

              else:
                 # Encode the signature parameters when the payload is not in byte form
                 signature_payload = (timestamp + api_key + recv_window + payload).encode("utf-8")

              # Generate signed authentication hash for the request
              signature = hmac.new(bytes(api_secret, "utf-8"), signature_payload, hashlib.sha256).hexdigest()

              # Build authentication headers for Bybit API request
              headers = {
                "X-BAPI-SIGN": signature,
                "X-BAPI-API-KEY": api_key,
                "X-BAPI-TIMESTAMP": timestamp,
                "X-BAPI-RECV-WINDOW": recv_window
              }

              # Check if the request uses multipart form data
              if content_type.startswith("multipart/form-data"):
                 # Add the multipart Content-Type including its boundary
                 headers["Content-Type"] = content_type

              # Construct target API endpoint URL
              request_url = self.bybit_api + endpoint

              # Execute request coroutine
              return await self.main_request_handler(method, headers, request_url, data_payload=payload)

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)

                   # Return a simplified error response to caller
                   return {"status": False, "respMsg": str(error)}


      async def main_request_handler(self, method, headers, request_url, nexora_request: bool=False, response_code=None, data_payload=None, json_payload=None):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Build request instance based on HTTP method
              if method.upper() == 'GET':
                 # Prepare GET request with query parameters
                 aiohttp_instance = self.aiohttp_session.request(method='GET', url=request_url, params=data_payload, headers=headers)

              else:
                 # Prepare POST request with payload body
                 aiohttp_instance = self.aiohttp_session.request(method='POST', url=request_url, headers=headers, data=data_payload, json=json_payload)

              # Execute HTTP request using shared aiohttp session
              async with aiohttp_instance as response:
                    # Extract the HTTP status code from the response
                    http_status_code = response.status

                    # Check if the response content type indicates JSON
                    if "application/json" not in response.headers.get("Content-Type", ""):
                       # Read the response body as plain text
                       response_body = await response.text()

                       # Set a default message for unrecognized responses
                       response_message = 'UnknownMesg'

                    else:
                       # Parse the response body as JSON
                       response_body = await response.json()

                       # Extract the response message from available response fields
                       response_message = response_body.get('ret_msg', response_body.get('respMsg'))

                    # Build normalized error response with raw API payload
                    raw_payload = {
                      "method": method,
                      "status": False,
                      "url": request_url,
                      "reqBody": data_payload,
                      "response": response_body,
                      "respMsg": response_message,
                      "status_code": http_status_code
                    }

                    # Check for unrecognized response messages or unsuccessful HTTP status codes
                    if response_message == 'UnknownMesg' or http_status_code != 200:
                       # Check if the request was made to the Nexora API
                       if nexora_request:
                          # Store the request URL and its corresponding response body
                          self.all_reponses.append({"request_url": request_url, "response_body": response_body})

                       # Construct an error message identifying the API that returned the unexpected response
                       error_message = 'Unknown Response From ' + ('NEXORA-API' if nexora_request else 'BYBIT-API')

                       # Print the formatted error message along with the function context
                       self.format_print(error_message, func_name)

                       # Return structured error response
                       return raw_payload

                    # Iterate through supported response code field names
                    for RespCodeKey in ["respCode", "ret_code", "retCode"]:
                        # Check if the current response code key exists in the payload
                        if RespCodeKey in response_body:
                           # Extract the API response code from the matching field
                           response_code = response_body.get(RespCodeKey)

                           # Stop searching once a matching response code is found
                           break

                    # Check if the request originated from Nexora
                    if nexora_request:
                       # Return the parsed response body directly
                       return response_body

                    # Check if Bybit API request completed successfully
                    elif response_code == 0:
                         # Return normalized success response payload
                         return {"status": True, "respMsg": response_message or "SUCCESS", "data": response_body.get('result', {})}

                    # Handle invalid request parameter errors
                    elif response_code == 10001:
                         # Return standardized parameter error response
                         return {"status": False, "respMsg": "Request parameter error."}

                    # Check if request failed due to expired timestamp
                    elif response_code == 10002:
                         # Return standardized timestamp expiration error
                         return {"status": False, "respMsg": "Timestamp expired"}

                    # Handle invalid API credentials
                    elif response_code == 10003:
                         # Return standardized API key error response
                         return {"status": False, "respMsg": "API key is invalid."}

                    # Handle invalid API secret credentials
                    elif response_code == 10004:
                         # Return standardized API secret error response
                         return {"status": False, "respMsg": "API secret is invalid."}

                    # Check for a Bybit API error indicating insufficient permissions
                    elif response_code == 10005:
                         # Disable execution loop to stop further processing
                         self.execution_loop = False

                         # Return empty response after handling the error
                         return {"status": False, "respMsg": "Permission denied"}

                    # Check for Bybit API error indicating IP mismatch
                    elif response_code == 10010:
                         # Disable execution loop to stop further processing
                         self.execution_loop = False

                         # Return empty response after handling the error
                         return {"status": False, "respMsg": "Unmatched ip"}

                    # Handle unexpected or unrecognized API response body
                    else:
                       # Return normalized error response with raw payload
                       return {"status": False, "respMsg": response_message, "response": response_body}

            # Handle request timeout errors
            except asyncio.TimeoutError:
                   # Return standardized timeout response
                   return {"status": False, "respMsg": "RequestTimeout"}

            # Handle connection-related failures
            except aiohttp.ClientConnectionError as error:
                   # Return standardized connection error response
                   return {"status": False, "respMsg": "ConnectionError"}

            # Handle generic aiohttp client exceptions
            except aiohttp.ClientError as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)

                   # Return normalized client error response
                   return {"status": False, "respMsg": "ClientError", "error": str(error)}

            except Exception as error:
                   # Disable execution loop to stop further processing
                   self.execution_loop = False

                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)

                   # Return normalized error response with raw payload
                   return {"status": False, "respMsg": str(error)}


      async def notify_counterparty(self, ID, over_pay: bool=False, success_msg: bool=False, welcome_msg: bool=False, uncompleted_trf: bool=False, bad_score: bool=False, payment_not_detected: bool=False,  wrong_amount: bool=False, mismatch_name: bool=False, third_party: bool=False, no_matched_trf: bool=False, message: str=''):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Select the tracked order record based on the caller's order section
              order_payload = self.sell_orders[ID]

              # Retrieve the buyer's name from the order details
              buyer_name = order_payload['order_details']['buyer_name']

              # Assign the appropriate confirmation message when the payment is successful
              if success_msg:
                 # Append a review request to the success message
                 assigned_message = f"{message}\n\nKindly drop a review. Thank you."

              elif welcome_msg:
                   # Extract the buyer's first name and capitalize it
                   buyer_firstname = buyer_name.capitalize().split()[0]

                   # Assign the automated welcome message and personalize it with the buyer's first name
                   assigned_message = self.automated_messages.get(70).replace('{{INFO}}', buyer_firstname)

              elif no_matched_trf:
                   # Assign the no-matching-transaction message
                   assigned_message = self.automated_messages[50]

              elif mismatch_name:
                   # Assign the beneficiary name mismatch message
                   assigned_message = self.automated_messages[60]

              elif third_party:
                   # Assign the third-party payment warning message
                   assigned_message = self.automated_messages[10]

              elif bad_score:
                   # Assign the payment verification failure message
                   assigned_message = self.automated_messages[30]

              elif payment_not_detected:
                   # Assign the payment-not-detected message
                   assigned_message = self.automated_messages[40]

              elif wrong_amount:
                   # Assign the wrong payment amount message
                   assigned_message = self.automated_messages.get(20).replace('{{INFO}}', message)

              elif over_pay:
                   # Retrieve the overpayment message and replace the INFO placeholder with the excess amount
                   assigned_message = self.automated_messages.get(90).replace('{{INFO}}', message)

              elif uncompleted_trf:
                   # Retrieve the automated message template and replace the INFO placeholder with the transaction status
                   assigned_message = self.automated_messages.get(80).replace('{{INFO}}', message)

              else:
                 # Raise an error when no valid notification state was provided
                 raise RuntimeError('Unable to determine the appropriate notification message')

              # Check if the message is neither a success nor a welcome message
              is_error_msg = not success_msg and not welcome_msg

              # Continue processing only when this is neither a success nor a welcome message
              if is_error_msg:
                 # Calculate the time remaining until the Credit Alert timeout is reached
                 time_difference = int(time.time() * 1_000) - order_payload['order_details']['payment_timestamp']

                 # Notify the Nexora service with the assigned message
                 self.emit_status_update("nexora", f"{assigned_message}\n\nOrder ID: {ID}")

                 # Stop processing while the payment timestamp is within the Credit Alert timeout window
                 if time_difference <= self.credit_alert_timeout:
                    # Wait for the Credit Alert window to expire before checking transactions
                    return False

                 # Check if the same support message has already been sent for this order
                 if assigned_message in order_payload['bot_messages']:
                    # Stop processing to prevent sending the support message again
                    return False

                 else:
                    # Add the successfully sent error message to the order's chat history
                    order_payload['bot_messages'].append(assigned_message)

              # Send the formatted message to the counterparty
              result = await self.send_chat_messages(ID, assigned_message)

              # Check if the message was sent successfully
              if result:
                 # Check if the message is an error notification
                 if is_error_msg:
                    # Mark the support message as sent for this unsuccessful operation
                    order_payload['support_message'] = True

                 # Check if this is a welcome message
                 if welcome_msg:
                    # Mark the welcome message as sent for this order
                    order_payload['welcome_msg'] = True

              # Return the response from the notification operation
              return result

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name, info=False)


      async def send_chat_messages(self, ID, message, content_type: str='str', endpoint='/v5/p2p/chat/message/send_v1'):
            # Retrieve the name of the current function
            func_name = inspect.currentframe().f_code.co_name

            try:
              # Retrieve the masked session ID associated with the current Buy order
              session_id = self.sell_orders[ID]['order_details']['session_id']

              # Prepare the request payload with the order and buyer session details
              payload = {
                "orderId": ID,
                "message": message,
                "sessionId": session_id,
                "contentType": content_type
              }

              # Send request through the unified Bybit request handler
              response = await self.format_request(endpoint, payload)

              # Validate response before continuing processing
              if not response:
                 # Halt execution if request failed or returned empty response
                 raise RuntimeError("Oops, an error occurred: Empty response")

              # Validate that the chat message request succeeded
              if response.get('status'):
                 # Confirm successful execution
                 return True

              # Retrieve the error message from the response
              error_message = response.get("respMsg", "error occurred while sending chat message")

              # Notify the external logger of the chat message failure
              self.emit_status_update("bybit", f"{func_name}: {error_message}")

            # Catch any exception that occurs within the try block
            except Exception as error:
                   # Print the formatted error prefix along with detailed exception information
                   self.format_print(error, func_name)


      def format_print(self, message, func_name, class_name: str='Nexora', info: bool=False, ending: str='\n'):
          # Apply the appropriate ANSI color to the log label
          lable = f'\033[93minfo\033[0m' if info else f'\033[91merror\033[0m'

          # Build the log context with the class, function, and log label
          context = f'[\033[95mSDE\033[0m]|\033[96m{class_name} → {func_name}\033[0m({lable}):'

          # Handle error messages through the dedicated error logger
          if not info or not (isinstance(message, str) or isinstance(message, int)):
             # Return the result from the error logging handler
             return self.log_error(message, prefix=context)

          # Print the formatted informational message with its context
          print (context, message, end=ending)


      def error_traceback(self, error):
          # Get traceback details from the exception
          error_info = traceback.extract_tb(error.__traceback__)

          if not error_info:
             # Return empty fields if no traceback found
             return {"func": None, "code": None, "lineno": None, "filename": None}

          # Retrieve the traceback frame
          tb = error.__traceback__

          while tb.tb_next:
                # Traverse to the last traceback frame
                tb = tb.tb_next

          # Retrieve the actual execution frame
          frame = tb.tb_frame

          # Retrieve the instance associated with the failing method
          instance = frame.f_locals.get('self')

          # Retrieve the actual class name
          class_name = type(instance).__name__ if instance is not None else None

          # Extract the fully qualified function name
          func = f"{frame.f_globals.get('__name__')}.{class_name}.{frame.f_code.co_name}" if class_name else f"{frame.f_globals.get('__name__')}.{frame.f_code.co_name}"

          # Extract the last call (actual error point)
          filename, lineno, _, code = error_info[-1]

          # Return structured error details
          return str({
            "code": code,          # Line of code that triggered the error
            "error": str(error),   # Error message as string
            "lineno": lineno,      # Line number of the error
            "function": func,      # Name of the function where error occurred
            "filename": filename   # Path of the file containing the error
          })


      def log_error(self, error, prefix: str='', line=('=' * 32), path='storage/rumtime_log.txt'):
          # Retrieve the name of the current Class
          class_name = self.__class__.__name__

          try:
            # Normalize error into a consistent string format
            error_details = error if (isinstance(error, str) or isinstance(error, dict)) else self.error_traceback(error)

            # Select append mode if the file exists, otherwise create it in write mode
            oppration = 'a' if os.path.exists(path) else 'w'

            # Open the runtime log file using the selected operation mode
            with open(path, oppration) as file:
                 # Capture current UTC timestamp for log entry
                 date = datetime.now(self.lagos_timezone).replace(microsecond=0)

                 if prefix:
                    # Build formatted log entry string
                    log_entry = f"{date}: {prefix} {error_details}\n{line}\n"

                 else:
                    # Build formatted log entry string
                    log_entry = f"{date}: {error_details}\n{line}\n"

                 # Output message to console for debugging/logging
                 print (log_entry, flush=True)

                 # Write log entry to persistent log file
                 file.write(log_entry)

          except Exception as error:
                 # Catch all unexpected exceptions and print a debug log
                 print (f'[SDE]|{class_name} → log_error(error):', str(error))
