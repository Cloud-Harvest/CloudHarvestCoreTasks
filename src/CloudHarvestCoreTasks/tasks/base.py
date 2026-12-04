from CloudHarvestCoreTasks.exceptions import TaskError

from datetime import datetime, timezone
from logging import getLogger
from typing import Any, List


logger = getLogger('harvest')


class TaskStatusCodes:
    """
    These are the basic status codes for any given Task object. Valid states are:
    - complete: The task has stopped and there are no more tasks to complete.
    - error: The task has stopped in an error state.
    - idle: The task is running but has no outstanding tasks.
    - initialized: The task has been created.
    - running: The task is currently processing data.
    - skipped: The task was skipped and did not run because a `when` condition was not met.
    - terminating: The task was ordered to stop and is currently attempting to shut down.
    """

    complete = 'complete'
    error = 'error'
    idle = 'idle'
    initialized = 'initialized'
    running = 'running'
    skipped = 'skipped'
    terminating = 'terminating'

    @classmethod
    def get_codes(cls):
        return [
            attr for attr in dir(cls)
            if not attr.startswith('__') and not callable(getattr(cls, attr))
        ]


class BaseTask:
    """
    The BaseTask class is responsible for managing a single task in a task chain. It provides the basic structure and
    methods that all tasks should have. BaseTask should not be instantiated directly, but should be inherited by
    subclasses that provide specific functionality.
    """

    def __init__(self,
                 name: str,
                 blocking: bool = True,
                 data: Any = None,
                 description: str = None,
                 ignore_filters: bool = False,
                 iterate: str = None,
                 on: dict = None,
                 task_chain: Any = None,
                 result_as: (dict or str) = None,
                 retry: dict = None,
                 filters:dict = None,
                 filterable_fields: List[str] = None,
                 when: str = None,
                 result_to_dict_key: str = None,
                 result_to_list_with_key: str = None,
                 safe: bool = False,
                 **kwargs):

        """
        BaseTask is the base class for all tasks in the Harvest project.
        It provides the basic structure and methods that all tasks should have.
        Tasks which inherit from BaseTask:
            - Must have a name attribute.
            - Are automatically added to the TaskRegistry.

        Arguments:
            name (str): The name of the task.
            blocking (bool): A boolean indicating whether the task is blocking or not. If True, the task will block the task chain until it completes.
            description (str): A brief description of what the task does.
            ignore_filters (bool): A boolean indicating whether to ignore user filters or not.
            iterate (str): A variable to iterate over.
            on (dict): A dictionary of task configurations for the task to run when it completes, errors, is skipped, or starts.
                >>> on = {
                >>>     'complete': [TaskConfiguration],
                >>>     'error': [TaskConfiguration],
                >>>     'skipped': [TaskConfiguration],
                >>>     'start': [TaskConfiguration]
                >>> }
            task_chain (chains.base.BaseTaskChain): The task chain that this task belongs to, if applicable.
            retry (dict): A dictionary of retry configurations for the task.
                >>> retry = {
                >>>     'delay_seconds': 1.0,                  # The number of seconds to delay before retrying the task.
                >>>     'max_attempts': 3,                     # The maximum number
                >>>     'when_error_like': '.*',               # A regex pattern to match the error message.
                >>>     'when_error_not_like': '.*',           # A regex pattern to match the error message.
                >>> }
            result_as (str or dict): The name of the variable to store the result of this task in the task chain's variables.
                >>> result_as = 'variable_name'
                >>> result_as = {
                >>>     'name': 'variable_name',
                >>>     'mode': 'append', 'extend', 'merge', 'overwrite'    # The mode to store the result in the variable. 'overwrite' is the default.
                >>>     'include': {'key': 'value'}                         # A dictionary of values to include in the result.
                >>> }
            filters (dict): A dictionary of user filters to apply to the data.
                >>> filters = {
                >>>     'accepted': '*',                        # Regex pattern to match the filters allowed in this Task.
                >>>     'add_keys': ['new_key'],                # Keys to add to the data.
                >>>     'count': True,                          # Returns a count of data instead of the data itself.
                >>>     'exclude_keys': ['key_to_exclude'],     # Keys to exclude from the data.
                >>>     'headers': ['header1', 'header2'],      # Headers to include in the data. Also sets the header and sort order unless 'sort' is also provided.
                >>>     'limit': 10,                            # The maximum number of records to return.
                >>>     'matches': [['keyA=valueA', 'keyB=valueB'], 'keyA=valueC'],     # A list of matches to apply to the data.
                >>>     'sort': ['keyA', 'keyB:desc']           # The keys to sort the data by.
                >>> }
            filterable_fields (List[str]): A list of fields that can be filtered by task. If not provided, all fields are considered filterable.
            safe (bool): When true, the task will not raise an error even if it fails. This is useful for non-critical tasks that should not stop the task chain from continuing. The task will still be marked as failed, but the task chain will continue to the next task.
            when (str): A string representing a conditional argument using Jinja2 templating. If provided, the task
                will only run if the condition evaluates to True.
            result_to_dict_key (str, optional): the results are converted to a dictionary under the specified key
            result_to_list_with_key (str, optional): the list of results is converted to a list of dictionaries under the specified key

                >>> when: {{ var.variable_name == "value" }}
        """

        # Assigned attributes
        self.name = name
        self.blocking = blocking
        self.data = data
        self.description = description
        self.ignore_filters = ignore_filters
        self.iterate = iterate
        self.on = on or {}
        self.output = None
        self.result_as = result_as
        self.retry = retry or {}
        from CloudHarvestCoreTasks.chains.base import BaseTaskChain
        self.task_chain: BaseTaskChain = task_chain
        self.when = when
        self.result_to_dict_key = result_to_dict_key
        self.result_to_list_with_key = result_to_list_with_key
        self.safe = safe

        # Programmatic attributes
        self.attempts = 0
        self.status = TaskStatusCodes.initialized
        self.original_template = None
        self.result = None
        self.meta = {}
        self.errors = []
        self.start = None
        self.end = None

        # Defaults < user
        self.filters = filters
        self.filterable_fields = filterable_fields or []

    @property
    def duration(self) -> float:
        """
        Returns the duration of the task in seconds.
        """

        return ((self.end or datetime.now(tz=timezone.utc)) - self.start).total_seconds() if self.start else -1

    @property
    def position(self) -> int:
        """
        Returns the position of the task in the task chain. Position is determined by the order in which the task was
        instantiated and placed into the TaskChain's top-level List. It is possible for the position to change should a
        task insert new tasks ahead of the task calling this method.

        If the task is not part of a task chain, this method will return -1 as it is possible for a Task.position to be
        0 when it is the first Task in the chain.
        """

        try:
            return self.task_chain.index(self)

        except ValueError:
            return -1

    @property
    def prefix(self) -> str:
        """
        Returns a string for log prefixing.
        """

        redis_name, task_index, task_name = (
            self.task_chain.redis_name if self.task_chain is not None else None,
            self.task_chain.index(self) + 1 if self.task_chain is not None else None,
            self.name
        )

        # If the 'redis_name' property exists, then the 'task_index' should be determinable.
        if redis_name and task_index:
            return f'{redis_name}[{task_index}].{task_name}'

        # This would occur if the task is not part of a task chain which is possible, though typically only
        # in testing scenarios.
        else:
            return task_name

    def apply_filters(self) -> 'BaseTask':
        """
        Applies user filters to the Task. The default user filter class is HarvestRecordSetUserFilter which is executed
        when on_complete() is called. This method should be overwritten in subclasses to provide specific functionality.
        """
        return self

    def method(self, *args, **kwargs) -> 'BaseTask':
        """
        This method should be overwritten in subclasses to provide specific functionality.
        """

        # Example code to simulate a long-running task.
        for i in range(10):

            # Make sure to include a block which handles termination
            if self.status == TaskStatusCodes.terminating:
                break

            from time import sleep
            sleep(1)

        # Set the data attribute to the result of the task, otherwise `as_result` will not populate.
        self.result = {'Test': 'Result'}

        return self

    def run(self) -> 'BaseTask':
        """
        Runs the task. This method will block until it completes, errors, or is terminated.

        Returns:
        BaseTask: The instance of the task.
        """

        try:
            max_attempts = self.retry.get('max_attempts') or 1

            while self.attempts < max_attempts:

                # Increment the number of attempts
                self.attempts += 1

                try:
                    self.on_start()

                    when_result = True

                    # Check of the `when` condition is met
                    if self.when and self.task_chain:
                        from CloudHarvestCoreTasks.templating import template_object
                        when_result = True if template_object(template={'result': '{{ ' + self.when + ' }}'},
                                                              variables=self.task_chain.variables).get('result') == 'True' else False

                    # If `self.when` condition is met or is None, run the method
                    if when_result:
                        self.method()

                    # Skip the task
                    else:
                        self.on_skipped()

                except BaseException as ex:
                    # If the `retry` directive is provided, check if the task should be retried. We include isinstance()
                    # to ensure that the retry directive is a dictionary.
                    if self.retry and isinstance(self.retry, dict):
                        from re import findall, IGNORECASE

                        # Collect the retry conditions
                        retry = (
                            # Check if the error is in the retry directive
                            findall(self.retry.get('when_error_like') or '.*', str(ex.args), flags=IGNORECASE)
                            if self.retry.get('when_error_like') else True,

                            # Check if the error is not in the retry directive
                            not findall(self.retry.get('when_error_not_like') or '.*', str(ex.args), flags=IGNORECASE)
                            if self.retry.get('when_error_not_like') else True,

                            # Check if the number of attempts is less than the maximum number of attempts
                            self.attempts < max_attempts,

                            # Check if the task is not terminating
                            self.status != TaskStatusCodes.terminating
                        )

                        retry = all(retry)

                        # If any of the above conditions are met and the number of attempts is less than the maximum
                        # number of attempts, retry the task. Otherwise, call the on_error() method.
                        if retry:
                            from time import sleep
                            sleep(self.retry.get('delay_seconds') or 1.0)
                            continue

                        # If the task should not be retried, call the on_error() method
                        else:
                            self.on_error(ex)
                            break

                    # No retry directive was provided, call the on_error() method
                    else:
                        self.on_error(ex)
                        break

                else:
                    # If the task was not skipped, call the on_complete() method
                    if self.status != TaskStatusCodes.skipped:

                        # If the result is a generator, convert it to a list. We do this at this stage instead of
                        # inside the on_complete() method to make sure any post-task processing will be handled on the
                        # entire data result instead against a generator which may not be accessible following the
                        # completion of self.method(). Additionally, on_complete() can be overwritten so it is possible
                        # this crucial step may be missed.

                        from types import GeneratorType
                        if isinstance(self.result, GeneratorType):
                            self.result = [r for r in self.result]

                        self.on_complete()
                        break


        except BaseException as ex:
            raise TaskError(self, ex) from ex

        finally:
            # Update the metadata with the task's status, duration, and other information
            self.meta |= {
                'attempts': self.attempts,
                'count': len(self.result) if hasattr(self, '__len__') else 1,
                'duration': self.duration,
                'status': self.status
            }

        return self

    def _run_on_directive(self, directive: str):
        """
        Runs the task directive specified by the caller.

        Args:
            directive (str): The name of the method that called this method.

        Returns:
            BaseTask: The instance of the task.
        """

        i = 1

        for d in (self.on.get(directive) or []):
            # If the task is blocking, insert the new task before the next task in the chain
            if self.blocking:
                self.task_chain.task_templates.insert(self.task_chain.position + i, d)

            # If the task is not blocking, append the new task to the end of the chain since the position of the current
            # task is not known.
            else:
                self.task_chain.task_templates.append(d)

            i += 1

        return self

    def on_complete(self) -> 'BaseTask':
        """
        Method to run when a task completes.
        This method may be overridden in subclasses to provide specific completion logic.

        Returns:
            BaseTask: The instance of the task.
        """

        if self.result_to_list_with_key:
            self.result = [
                {self.result_to_list_with_key: record}
                for record in self.result
            ]

        if self.result_to_dict_key:
            self.result = {
                self.result_to_dict_key: self.result
            }

        # If defined in the `result_as`, included values will be populated into the result
        if isinstance(self.result_as, dict):
            include = self.result_as.get('include')

            if isinstance(include, dict):
                if isinstance(self.result, dict):
                    self.result |= include

                elif isinstance(self.result, list):
                    for record in self.result:
                        if isinstance(record, dict):
                            record |= include

        # Store the result in the task chain's variables if a result_as variable is provided
        if self.result_as and self.task_chain:
            if isinstance(self.result_as, dict):
                result_as_name = self.result_as.get('name')
                result_as_mode = self.result_as.get('mode') or 'overwrite'

            else:
                result_as_name = self.result_as
                result_as_mode = 'overwrite'

            match result_as_mode:
                case 'append':
                    self.task_chain.variables[result_as_name].append(self.result)

                case 'extend':
                    self.task_chain.variables[result_as_name].extend(self.result)

                case 'locked':
                    if result_as_mode not in self.task_chain.variables:
                        self.task_chain.variables[result_as_name] = self.result

                case 'merge':
                    self.task_chain.variables[result_as_name] |= self.result

                # The default behavior is to override the variable
                case _:
                    self.task_chain.variables[result_as_name] = self.result

        # Run the on_complete directive
        self._run_on_directive('complete')

        # Update the end time of the task
        self.end = datetime.now(tz=timezone.utc)

        # Update the status of the task
        self.status = TaskStatusCodes.complete

        return self

    def on_error(self, ex: BaseException) -> 'BaseTask':
        """
        Method to run when a task errors.
        This method may be overridden in subclasses to provide specific error handling logic.

        Args:
            ex (Exception): The exception that occurred.

        Returns:
            BaseTask: The instance of the task.
        """
        # from traceback import format_exception
        # format_exception(ex)
        # logger.error(f'{self.prefix}: {ex}')
        if self.safe:
            logger.warning(f'{self.prefix}: the task failed while "safe" was enabled: {ex}')

        else:
            TaskError(self, ex)

        self._run_on_directive('error')

        return self

    def on_skipped(self) -> 'BaseTask':
        """
        Method to run when a task is skipped.
        This method may be overridden in subclasses to provide specific skip logic.

        Returns:
            BaseTask: The instance of the task.
        """

        self.status = TaskStatusCodes.skipped

        self._run_on_directive('skipped')

        return self

    def on_start(self) -> 'BaseTask':
        """
        Method to run when a task starts but before `method()` is called.
        This method may be overridden in subclasses to provide specific start logic.

        Returns:
            BaseTask: The instance of the task.
        """

        self.status = TaskStatusCodes.running
        self.start = datetime.now(tz=timezone.utc)

        self._run_on_directive('start')

        return self

    def terminate(self) -> 'BaseTask':
        """
        Terminates the task.
        This method may be overridden in subclasses to provide specific termination logic.

        Returns:
            BaseTask: The instance of the task.
        """

        self.status = TaskStatusCodes.terminating
        logger.warning(f'Terminating task {self.name}')

        return self


class BaseDataTask(BaseTask):
    """
    The BaseDataTask class is responsible for managing a task that retrieves data from a data connection-based data
    provider. A data provider could be a database, an API, or a cache. The BaseDataTask class provides the basic structure
    and methods that all data tasks should have. BaseDataTask may be instantiated directly or inherited by subclasses that
    provide specific functionality.
    """

    # The connection key map is used to map the connection attributes to the appropriate attributes in the subclass.
    # base_configration_key: The attribute in the BaseDataTask class.
    # driver_configuration_key: The attribute specific to the data provider driver / module.
    # Format: (base_configuration_key, driver_configuration_key)
    CONNECTION_KEY_MAP = (
        ('host', 'host'),
        ('port', 'port'),
        ('username', 'username'),
        ('password', 'password'),
        ('database', 'database')
    )

    # Connection pools are used to store connections to the data provider. This reduces the number of connections to the
    # data provider and allows us to reuse connections. Override this attribute in subclasses to provide data provider
    # specific connection pools.
    CONNECTION_POOLS = {}

    # The required configuration keys are used to validate the configuration of the task. All keys in this tuple must
    # be provided for the Task to be considered valid. Override this attribute in subclasses to provide data provider
    # specific configuration keys.
    REQUIRED_CONFIGURATION_KEYS = ()

    def __init__(self,
                 silo: str,
                 command: str = None,
                 arguments: dict = None,
                 query_retry_max_attempts: int = 3,
                 query_retry_delay_seconds: float = 1.0,
                 *args, **kwargs):
        """
        Initializes a new instance of the BaseDataTask class. In order to instantiate a BaseDataTask, a configuration
        dictionary must be provided. This dictionary should contain the necessary information to connect to the data
        provider. Specific keys are identified in the REQUIRED_CONFIGURATION_KEYS attribute which is overridden in
        subclasses.

        Typically, 'silo' or the host configuration is required. If 'silo' is provided, the configuration is retrieved
        from the stored Silos dictionary. 'silo' always takes precedence over the host configuration.

        Args:
            silo (str, optional): The name of the silo to use for the task. Defaults to None.
            command (str, optional): The command to run on the data provider. Defaults to None. Subclasses should implement a default command.
            arguments (dict, optional): Arguments to pass to the command.
            query_retry_max_attempts (int, optional): The maximum number of attempts to retry a query. Defaults to 3.
            query_retry_delay_seconds (float, optional): The number of seconds to wait before retrying a query. Defaults to 1.0.
        """

        # Initialize the BaseTask class
        super().__init__(*args, **kwargs)

        from CloudHarvestCoreTasks.silos import get_silo

        # Assigned attributes
        self.silo = get_silo(silo)
        self.arguments = arguments or {}
        self.command = command
        self.query_retry_max_attempts = query_retry_max_attempts or 3
        self.query_retry_delay_seconds = query_retry_delay_seconds or 1.0

        # Programmatic attributes
        self.calls = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return None

    def retryable_execution(self, retryable_exceptions: tuple, client_object: object, *args, **kwargs) -> Any:
        """
        This method executes the function of a client object and retries it if it raises a retryable exception. The
        number of attempts and delay between attempts are determined by the query_retry_max_attempts and
        query_retry_delay_seconds attributes.

        This retry logic is distinct from the larger Task retry logic because it is specific to the execution of
        commands against a data provider. An assumption is made that data provider commands may fail due to transient
        issues such as network issues, timeouts, or rate limiting. To that end, the retryable_exceptions argument
        must be provided by the caller to specify which exceptions are considered retryable.

        Args:
            retryable_exceptions (tuple): A list of exceptions that are considered retryable.
            client_object (object): The client object to execute the command on.
            *args: The arguments to pass to the command.
            **kwargs: The keyword arguments to pass to the command.
        """

        attempts = 0
        while True:
            attempts += 1

            try:
                # Some methods support args and kwargs, some only args, some only kwargs, and some neither. Therefore,
                # we provide for all four scenarios. This kind of flexibility is required because the BaseDataTask is
                # designed to be generic and work with any subclassed data provider.
                if args and kwargs:
                    return getattr(client_object, self.command)(*args, **kwargs)

                elif args:
                    return getattr(client_object, self.command)(*args)

                elif kwargs:
                    return getattr(client_object, self.command)(**kwargs)

                else:
                    return getattr(client_object, self.command)()

            except retryable_exceptions as e:
                if attempts >= self.query_retry_max_attempts:
                    raise TaskError(self, f'MaxAttempts reached for command `{self.command}`. {e}') from e

                else:
                    from time import sleep
                    logger.debug(f'{self.prefix}: Retrying command `{self.command}`({attempts}/{self.query_retry_max_attempts})')
                    sleep(self.query_retry_delay_seconds)

            except Exception as e:
                raise TaskError(self, f'Error executing command `{self.command}`. {e}') from e


class BaseFilterableTask(BaseTask):
    """
    The BaseFilterableTask class is a subclass of the BaseTask class and is used to manage a task that can be filtered
    based on user-defined filters.

    Attributes:
        filters (dict): A dictionary of user filters to apply to the data.
    """

    def __init__(self,
                 filters: str = None,
                 order_of_operations: List[str] = None,
                 add_keys: List[str] = None,
                 count: bool = False,
                 exclude_keys: List[str] = None,
                 headers: List[str] = None,
                 limit: int = None,
                 matches: List[List[str]] = None,
                 sort: List[str] = None,
                 *args, **kwargs
                 ):
        """
        Initializes a new instance of the BaseFilterableTask class.

        Args:

        """

        super().__init__(*args, **kwargs)

        # The accepted filter is a regular expression that determines which filters are accepted by the task. If a filter
        # is not accepted, it will be ignored. To accept all filters, provide a string like '.*'. To accept no filters,
        # provide None (default)
        self.filters = filters

        # The default order of operations for all filters. This order is used to ensure that the filters are applied in an
        # optimal and consistent manner.
        self.order_of_operations = order_of_operations or (
            'add_keys',     # Need all possible keys for matching and sorting
            'matches',      # Filter the data
            'sort',         # Sort the data
            'limit',        # Limit the data
            'exclude_keys', # Exclude keys from the data
            'headers',      # Set the headers of the data
            'count'         # Return a count of the data
        )

        # By default, FilterableTasks will always try to include the following keys in its records. These keys are not
        # added to report headers; however, they should be present in the underlying JSON if they exist or can be
        # resolved in the query chain.
        self.add_hidden_keys = [
            'Harvest.Active',
            'Harvest.Dates.LastSeen',
            'Harvest.UniqueIdentifier'
        ]

        # Sets the values
        self.add_keys = self.set_accepted_filters('add_keys', add_keys, [])
        self.count = self.set_accepted_filters('count', count, False)
        self.exclude_keys = self.set_accepted_filters('exclude_keys', exclude_keys, [])
        self.headers = self.set_accepted_filters('headers', headers, [])
        self.limit = self.set_accepted_filters('limit', limit, None)
        self.matches = self.set_accepted_filters('matches', matches, [])
        self.sort = self.set_accepted_filters('sort', sort, [])

    def set_accepted_filters(self, filter_name: str, filter_value: Any, default_value: Any) -> Any:
        if self.filters is None:
            return default_value

        from re import compile
        try:
            filters = compile(self.filters)

        except BaseException as ex:
            raise TaskError(self, f'Invalid filter regex: `{self.filters}`') from ex

        return filter_value or default_value if filters.match(filter_name) else default_value

    def apply_filters(self) -> 'BaseFilterableTask':
        """
        This method applies the user filters to the data based on the ORDER_OF_OPERATIONS.
        """

        for operation in self.order_of_operations:
            getattr(self, f'_filter_{operation}')()

        return self

    def filter_keys(self) -> List[str]:
        """
        This method returns the expected keys of the data based on the provided headers, add_keys, and exclude_keys.

        Returns
        A list of the headers of the data.
        """

        # If the task chain has headers, we use them as the default headers for the task
        if hasattr(self.task_chain, 'headers'):
            headers = self.headers or self.task_chain.headers

        else:
            headers = self.headers

        return [
            header for header in (headers + self.add_keys + self.add_hidden_keys)
            if header not in self.exclude_keys
        ]

    def _filter_add_keys(self, *args, **kwargs):
        pass

    def _filter_count(self, *args, **kwargs):
        pass

    def _filter_exclude_keys(self, *args, **kwargs):
        pass

    def _filter_headers(self, *args, **kwargs):
        pass

    def _filter_limit(self, *args, **kwargs):
        pass

    def _filter_matches(self, *args, **kwargs):
        pass

    def _filter_sort(self, *args, **kwargs):
        pass
