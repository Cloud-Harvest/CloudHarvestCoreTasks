from CloudHarvestCorePluginManager.decorators import register_definition
from CloudHarvestCoreTasks.dataset import WalkableDict
from CloudHarvestCoreTasks.tasks.base import BaseTask
from CloudHarvestCoreTasks.exceptions import TaskError

from logging import getLogger
from typing import List
from pymongo import ReplaceOne

logger = getLogger('harvest')


@register_definition(name='harvest_update', category='task')
class HarvestUpdateTask(BaseTask):
    """
    The HarvestTask class is a subclass of the MongoTask class. It represents a task that performs the steps necessary
    to upload data collected in a BaseHarvestTaskChain to a MongoDB database.
    """

    REQUIRED_METADATA_FIELDS = (
        'Platform',                     # The Platform (ie AWS, Azure, Google)
        'Service',                      # The Platform's service name (ie RDS, EC2, GCP)
        'Type',                         # The Service subtype, if applicable (ie RDS instance, EC2 event)
        'Account',                      # The Platform account name or identifier
        'Region',                       # The geographic region name for the Platform
        'UniqueIdentifierKeys',         # UniqueIdentifierKeys requires at least one value, so .0 is expected
        'SingletonKeys',                # SingletonKeys defaults to UniqueIdentifierKeys if not specified
        'Singleton',                    # A dictionary of singleton key/value pairs used to recollect single records
        'Dates.LastSeen',               # The date indicating when the record was last collected by Harvest
        'Active',                       # A boolean indicating if the record is active
        'TaskChainId',                  # The ID of the task chain that collected the data
        'ParentTaskId',                 # The ID of the request which initiated the task chain
    )

    def __init__(self, *args, **kwargs):
        """
        Initializes a new instance of the HarvestRecordUpdateTask class. This class is used to update records in the
        destination silo, pstar, and the metadata silos with the data collected in the BaseHarvestTaskChain. This task
        is automatically added to the end of the task chain by the BaseHarvestTaskChain class.

        HarvestRecordUpdateTask accepts no arguments. They are instead supplied by the BaseHarvestTaskChain. Indeed,
        the HarvestRecordUpdateTask exists to separate the functionality of updating records from the BaseHarvestTaskChain
        so that metrics for the update process can be collected separately from the data collection.

        Although not an argument, the HarvestRecordUpdateTask requires that it have a parent task chain that is an
        instance of BaseHarvestTaskChain. This is enforced in the __init__ method.
        """

        super().__init__(*args, **kwargs)

        # Ensure that the task chain is a BaseHarvestTaskChain
        from CloudHarvestCoreTasks.chains.harvest import BaseHarvestTaskChain
        if not isinstance(self.task_chain, BaseHarvestTaskChain):
            raise TaskError(self, 'HarvestTask must be used in a BaseHarvestTaskChain.')

        # Type hint for the task_chain attribute
        from typing import cast
        self.task_chain = cast(BaseHarvestTaskChain, self.task_chain)

        # Collection-specific indexes to be created in the destination silo
        default_indexes = [
            {'keys': ['Harvest.Active']},
            {'keys': ['Harvest.Account']},
            {'keys': ['Harvest.AccountId']},
            {'keys': ['Harvest.AccountName']},
            {'keys': ['Harvest.Region']},
            {'keys': ['Harvest.UniqueIdentifier'], 'unique': True}
        ]

        [
            index.update({'background': True, 'comment': 'default index'})
            for index in default_indexes
        ]

       # Combine the default indexes with the provided indexes in the format accepted by the Silo.add_indexes() method
        self.indexes = {
            self.task_chain.replacement_collection_name: default_indexes + (self.task_chain.original_template.get('indexes') or [])
        }

    @property
    def pstar_identifier(self) -> dict:
        return {
            'Platform': self.task_chain.platform,
            'Service': self.task_chain.service,
            'Type': self.task_chain.type,
            'Account': self.task_chain.account,
            'Region': self.task_chain.region or 'global'
        }

    def method(self) -> 'HarvestUpdateTask':
        """
        Executes the task.

        Returns
            HarvestUpdateTask: The current instance of the HarvestTask class.
        """
        # Do this first in the event that the unique index does not already exist
        self.ensure_unique_identifier_index()

        self.meta['Stages'] = []

        # Validate the Task can reach the required silos
        from CloudHarvestCoreTasks.silos import get_silo
        for silo_name in (self.task_chain.destination_silo, 'harvest-core'):
            try:
                get_silo(silo_name).connect().server_info()

            except BaseException as ex:
                raise TaskError(self, f'Unable to connect to the {silo_name} silo.', ex) from ex

        # #33 - If the task chain has errors, we do not execute the HarvestUpdateTask. We do this to prevent record
        # deactivation caused by a failed data collection or post-collection operation. We will still record the
        # PSTAR and perform indexing checks.
        if self.task_chain.errors or self.task_chain.result.get('errors'):
            self.result = {
                'RecordsProcessed': 0,
                'RecordsReplaced': 0,
                'DeactivationResults': {}
            }

            self.errors.append('HarvestUpdateTask skipped due to errors in the task chain.')

        else:
            try:
                # Attach metadata to the records
                data = self.attach_metadata_to_records()

                # Bulk Replace the records in the destination silo and the metadata in the metadata silo
                unique_identifiers = self.replace_bulk_records(data)

                # Deactivate records that were not found in this data collection operation on the destination silo and the metadata silo
                deactivation_results = self.deactivate_records(unique_identifiers)

                # The results of this task are the number of records processed, replaced, and deactivated
                self.result = {
                    'RecordsProcessed': len(data),
                    'RecordsReplaced': len(unique_identifiers),
                    'DeactivationResults': deactivation_results
                }

            except BaseException as ex:
                # If an error occurs, we call TaskError without raising to record the error but not stop the HarvestUpdateTask
                TaskError(self, 'Error during HarvestUpdateTask execution.', ex)

        # Record the results in the task chain collection metadata
        self.record_pstar()

        # If indexes were specified in the task chain, add them to the silo
        if self.indexes:
            silo = get_silo(self.task_chain.destination_silo)
            silo.add_indexes(self.indexes)

        return self

    def attach_metadata_to_records(self) -> List[dict]:
        """
        This method attaches metadata to the records in the data list. It also generates the UniqueIdentifier for each record.

        Returns
            List[dict]: The list of records with the attached metadata.
        """
        from copy import deepcopy

        metadata = self.build_metadata()

        # Take the result from the second to last task in the task chain and attach the metadata to each record
        # The last task in the chain is this harvest_update task, so results must be from the preceding task
        data = self.task_chain.variables.get('result') or self.task_chain[-2].result or []

        # Make sure the data is a DataSet object
        from CloudHarvestCoreTasks.dataset import DataSet
        data = DataSet(data) if not isinstance(data, DataSet) else data

        for record in data or []:
            # Make sure the Harvest metadata field exists
            if 'Harvest' not in record.keys():
                record['Harvest'] = {}

            # Merges any existing metadata with the new metadata, overwriting any existing fields
            record['Harvest'] |= deepcopy(metadata)

            # Generate this record's unique filter, which is a single string which combines the values of the  unique
            # identifier keys. We accept that some values might be null and ignore them.
            unique_identifier = []
            for field in metadata['UniqueIdentifierKeys']:
                field_value = record.walk(field)

                if field_value is not None:
                    unique_identifier.append(str(field_value))

            unique_identifier = '-'.join(unique_identifier)

            if not unique_identifier:
                raise ValueError("UniqueIdentifier cannot be empty. Ensure that at least one of the UniqueIdentifierKeys has a value.")

            # Attach existing metadata to the record
            record['Harvest']['UniqueIdentifier'] = unique_identifier

            # The 'Account' field is a special case. It can be either the AccountName or the AccountId, depending on the data source.
            record['Harvest']['Account'] = record.walk('Harvest.AccountName') or record.walk('Harvest.AccountId') or record.walk('Harvest.Account')

            # Create the singleton dictionary based on the singleton keys
            singleton = {
                key.replace('.', '_'): record.walk(key)
                for key in metadata['SingletonKeys']
            }

            # Set the singleton dictionary on the record's Harvest metadata.
            record['Harvest']['Singleton'] = singleton

            # Validate that all required metadata fields are present
            missing_fields = [
                field for field in self.REQUIRED_METADATA_FIELDS
                if record.walk(f'Harvest.{field}') is None
            ]

            if missing_fields:
                raise TaskError(self, f'Missing required metadata fields: {missing_fields}')

        return data

    def build_metadata(self) -> dict:
        """
        This method generates metadata for the task chain based on the class attributes and the task chain's metadata.
        """
        from datetime import datetime, timezone

        # PSTAR data
        pstar = {
            'Platform': self.task_chain.platform,
            'Service': self.task_chain.service,
            'Type': self.task_chain.type,
            'Account': self.task_chain.account,
            'Region': self.task_chain.region,
            'UniqueIdentifierKeys': self.task_chain.unique_identifier_keys,
            'SingletonKeys': self.task_chain.singleton_keys,
            'Active': True,  # Active by default because records found in this collection process are known to exist
            'TaskChainId': self.task_chain.id if self.task_chain else None,
            'ParentTaskId': self.task_chain.parent if self.task_chain else None,
            'TemplateIdentifier': self.task_chain.template_identifier
        }

        dates = {
            'Dates': {
                'DeactivatedOn': None,
                'LastSeen': datetime.now(tz=timezone.utc).isoformat()
            }
        }

        # Records Silo information
        silo = {
            'Silo': {
                'Name': self.task_chain.destination_silo,
                'Collection': self.task_chain.replacement_collection_name
             }
        }

        # Merge the components into a single metadata dictionary
        result = WalkableDict(pstar | dates | silo)
        return result

    def replace_bulk_records(self, data: List[dict]) -> list:
        """
        This method Replaces a list of records into the specified silo.

        Args:
            data (List[dict]): The list of records to Replace.

        Returns
            list: The list of unique filters for the records that were processed.
        """
        replacements = []
        metadata =[]

        for record in data:
            # Remove an existing MongoDb _id field if it exists. This happens if the data source is MongoDB. We don't
            # want to set the _id field because it is the primary key in MongoDB which should not be overwritten by this process.
            from bson import ObjectId
            if isinstance(record.get('_id'), ObjectId):
                record.pop('_id')

            # Create/replace the data records
            replace_resource = ReplaceOne(filter={'Harvest.UniqueIdentifier': record['Harvest']['UniqueIdentifier']},
                                          replacement=record,
                                          upsert=True)

            # Gather the extra metadata fields for the record
            extras = {
                field: WalkableDict(record).walk(field)
                for field in self.task_chain.extra_metadata_fields
            }

            # Create/replace the metadata record
            replace_meta = ReplaceOne(filter={'UniqueIdentifier': record['Harvest']['UniqueIdentifier']},
                                      replacement=record['Harvest'] | {'Tags': record.get('Tags') or {}} | extras,
                                      upsert=True)

            replacements.append(replace_resource)
            metadata.append(replace_meta)

        # Perform database replacement operations
        if replacements:
            # Replace the existing resource records
            replacement_results = self.bulk_replace(silo_name=self.task_chain.destination_silo,
                                                    collection=self.task_chain.replacement_collection_name,
                                                    prepared_replacements=replacements)

            self.meta['Stages'].append({'BulkReplaceDocuments': replacement_results})


        if metadata:
            # Replace the existing metadata records
            metadata_results = self.bulk_replace(silo_name='harvest-core',
                                                 collection='metadata',
                                                 prepared_replacements=metadata)

            # Store the results in the metadata
            self.meta['Stages'].append({'BulkReplaceMetadata': metadata_results})

        # Gather ObjectId's of all the records that were processed based on the record['Harvest']['UniqueIdentifier']
        # and return them as a list for use in the deactivation process
        return [
            record['Harvest']['UniqueIdentifier']
            for record in data
        ]

    def deactivate_records(self, unique_identifiers: List[str]) -> dict:
        """
        This method deactivates records that were not found in the current collection based on their unique filters.

        Args:
            unique_identifiers (List[str]): The list of unique filters for the records to deactivate.

        Returns
            dict: The result of the deactivation operation.
        """
        try:
            from datetime import datetime, timezone
            from CloudHarvestCoreTasks.silos import get_silo

            # Deactivate Records that were not found in this data collection operation (assumed to be inactive)
            # We filter on the following fields to ensure we don't deactivate records that are collected in other processes:
            # - UniqueIdentifier not in the list of unique filters
            # - Account
            # - Region

            deactivate_records_start = datetime.now(tz=timezone.utc)
            deactivation_timestamp = datetime.now(tz=timezone.utc).isoformat()

            from pymongo import MongoClient
            silo = get_silo(self.task_chain.destination_silo)
            client: MongoClient = silo.connect()

            collection = client[silo.database][self.task_chain.replacement_collection_name]
            deactivate_records = []

            if self.task_chain.mode == 'all':
                # Records to be deactivated
                deactivate_records = [
                    record['UniqueIdentifier'] for record in
                    collection.aggregate([
                        {
                            '$match': {
                                'Harvest.Active': True,                             # Only consider active records
                                'Harvest.AccountId': self.task_chain.account,       # Must use AccountId here because self.task_chain.account is always the id number
                                'Harvest.Region': self.task_chain.region,
                                'Harvest.UniqueIdentifier': {'$nin': unique_identifiers}
                            },
                        },
                        {
                            '$project': {
                                'UniqueIdentifier': '$Harvest.UniqueIdentifier'
                            }
                        }
                    ])
                ]

            else:
                # Singleton mode only deactivates the single record specified in InputUniqueIdentifier if it was not
                # updated in this collection operation. This is to prevent deactivation of other records in the same
                # account/region which should go untouched.
                if self.task_chain.variables.get('InputUniqueIdentifier') not in unique_identifiers:
                    deactivate_records = [
                        self.task_chain.variables.get('InputUniqueIdentifier')
                    ]

            if deactivate_records:
                # Deactivate Records that were not found in this data collection operation (assumed to be inactive)
                deactivated_replacements = silo.connect()[silo.database][self.task_chain.replacement_collection_name].update_many(
                    filter={
                        'Harvest.Active': True,  # Only deactivate active records
                        'Harvest.UniqueIdentifier': {'$in': deactivate_records},
                    },
                    update={
                        '$set': {
                            'Harvest.Active': False,
                            'Harvest.Dates.DeactivatedOn': deactivation_timestamp
                        }
                    }
                )

                deactivated_match_count = deactivated_replacements.matched_count
                deactivated_modified_count = deactivated_replacements.modified_count
                is_no_op = False

            else:
                deactivated_match_count = 0
                deactivated_modified_count = 0
                is_no_op = True

            # Record the deactivation operation in the Task metadata
            self.meta['Stages'].append({'DeactivateDocuments': {
                'StartTime': deactivate_records_start,
                'DeactivatedDocuments': {
                    'matched': deactivated_match_count,
                    'modified': deactivated_modified_count,
                    'no_op': is_no_op
                },
                'EndTime': datetime.now(tz=timezone.utc)
            }})

            # Deactivate Metadata records that were not found in this data collection operation (assumed to be inactive)
            # Deactivate Records that were not found in this data collection operation (assumed to be inactive)
            # We filter on the following fields to ensure we don't deactivate records that are collected in other processes:
            # - UniqueIdentifier not in the list of unique filters
            # - Silo
            # - Collection
            # - Account
            # - Region
            deactivate_metadata_start = datetime.now(tz=timezone.utc)

            if deactivate_records:
                silo = get_silo('harvest-core')
                deactivated_metadata = silo.connect()[silo.database]['metadata'].update_many(
                    filter={
                        'Silo.Name': self.task_chain.destination_silo,
                        'Silo.Collection': self.task_chain.replacement_collection_name,
                        'AccountId': self.task_chain.account,
                        'Region': self.task_chain.region,
                        'UniqueIdentifier': {'$nin': unique_identifiers},
                        'Active': True
                    },
                    update={
                        '$set': {
                            'Active': False,
                            'Dates.DeactivatedOn': deactivation_timestamp
                        }
                    }
                )

                deactivate_meta_matched_count = deactivated_metadata.matched_count
                deactivate_meta_modified_count = deactivated_metadata.modified_count

            else:
                deactivate_meta_matched_count = 0
                deactivate_meta_modified_count = 0

            # Record the deactivation operation in the Task metadata
            self.meta['Stages'].append({'DeactivateMetadata': {
                'StartTime': deactivate_metadata_start,
                'DeactivatedMetadata': {
                    'matched': deactivate_meta_matched_count,
                    'modified': deactivate_meta_modified_count
                },
                'EndTime': datetime.now(tz=timezone.utc)
            }})

        except BaseException as ex:
            from traceback import format_exc
            raise TaskError(self, f'Error deactivating records.', ex) from ex

        else:
            return {
                'Replacements': {
                    'matched': deactivated_match_count,
                    'modified': deactivated_modified_count
                },
                'Metadata': {
                    'matched': deactivate_meta_matched_count,
                    'modified': deactivate_meta_modified_count
                }
            }

    def record_pstar(self) -> 'HarvestUpdateTask':
        """
        This method records metadata about data collection operations in the harvest-core/pstar collection

        Returns
            HarvestUpdateTask: The current instance of the HarvestUpdateTask class.
        """

        from CloudHarvestCoreTasks.silos import get_silo
        from pymongo import MongoClient

        silo = get_silo('harvest-core')
        client: MongoClient = silo.connect()

        collection = client['harvest']['pstar']

        # Get the old PSTAR record
        old_pstar = collection.find_one(self.pstar_identifier) or {}

        original_count = 0 if old_pstar.get('Count') is None else old_pstar['Count']

        from copy import deepcopy
        metrics = deepcopy(self.task_chain.result['metrics'][-1])     # Provides totals for all metric stages
        metrics['Stages'] = len(self.task_chain)

        if original_count > 0 and self.result['RecordsProcessed'] == 0:
            # Indicates that records were previously seen for this PSTAR, but no longer
            metrics['Records'] = -1

        else:
            metrics['Records'] = self.result['RecordsProcessed']

        # Although the convention in Redis is to use lower-case for fields, we use upper-case in MongoDB.
        result = self.pstar_identifier | metrics | {'Errors': self.task_chain.result['errors']} | {'TaskChainId': self.task_chain.id if self.task_chain else None, 'ParentTaskId': self.task_chain.parent if self.task_chain else None}

        collection.replace_one(self.pstar_identifier, result, upsert=True)

        return self

    def bulk_replace(self, silo_name: str, collection: str, prepared_replacements: List[ReplaceOne]) -> dict:
        """
        This method performs a bulk Replace operation on the specified silo.

        Args:
            silo_name (str): The name of the silo where the records will be Replaced.
            collection (str): The name of the collection where the records will be Replaced.
            prepared_replacements (List[ReplaceOne]): The list of Replace operations to perform.

        Returns
            dict: The result of the Replace operation.
        """
        from datetime import datetime, timezone
        from CloudHarvestCoreTasks.silos import get_silo

        start_time = datetime.now(tz=timezone.utc)

        silo = get_silo(silo_name)
        client = silo.connect()

        chunk_size = 1000  # Maximum number of operations per bulk write
        bulk_replace_results = {}

        while True:
            # If there are no more prepared replacements, exit the loop
            if not prepared_replacements:
                break

            # The end of the chunk is either the chunk size or the end of the list
            bulk_end = chunk_size if chunk_size <= len(prepared_replacements) else None

            # Perform the bulk write operation
            write_attempts = 0

            while True:
                try:
                    # Write records to the backend database
                    write_result = client[silo.database][collection].bulk_write(requests=prepared_replacements[0:bulk_end])
                    break

                except Exception as e:
                    # If we exceed the maximum attempts, raise the error
                    if write_attempts > 10:
                        raise e

                    # Allow retry when writing data to the backend database
                    write_attempts += 1
                    logger.debug(f'{self.prefix}: error recording records to backend: {e}')

                    from time import sleep
                    sleep(.25 * write_attempts)

            # Consolidate the write output results
            for key, value in write_result.bulk_api_result.items():
                if isinstance(value, int):
                    bulk_replace_results[key] = (bulk_replace_results.get(key) or 0) + value

                elif isinstance(value, list):
                    bulk_replace_results[key] = (bulk_replace_results.get(key) or []) + value

            # Remove the processed replacements from the list
            del prepared_replacements[0:bulk_end]

        return {
            'StartTime': start_time,
            'BulkReplaceResults': bulk_replace_results,
            'EndTime': datetime.now(tz=timezone.utc),
        }

    def ensure_unique_identifier_index(self) -> 'HarvestUpdateTask':
        """
        This method ensures that the UniqueIdentifier index is created on the specified silo and collection.

        Returns
            bool: True if the index was created successfully, False otherwise.
        """
        from CloudHarvestCoreTasks.silos import get_silo
        from pymongo import MongoClient

        try:
            # On the collection where the records are being replaced
            silo = get_silo(self.task_chain.destination_silo)
            client: MongoClient = silo.connect()

            collection = client[silo.database][self.task_chain.replacement_collection_name]

            # Create the UniqueIdentifier index if it doesn't exist
            collection.create_index([('Harvest.UniqueIdentifier', 1)], unique=True)

        except Exception as ex:
            logger.error(f'{self.prefix}: {ex}')

        try:
            # On the metadata collection
            silo = get_silo('harvest-core')
            client: MongoClient = silo.connect()
            collection = client[silo.database]['metadata']
            collection.create_index([('UniqueIdentifier', 1)], unique=True)

        except Exception as ex:
            logger.error(f'{self.prefix}: {ex}')

        return self
