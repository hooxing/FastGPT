import { MongoDatasetData } from '@fastgpt/service/core/dataset/data/schema';
import {
  type CreateDatasetDataProps,
  type PatchIndexesProps,
  type UpdateDatasetDataProps
} from '@fastgpt/global/core/dataset/controller';
import { insertDatasetDataVector } from '@fastgpt/service/common/vectorDB/controller';
import { jiebaSplit } from '@fastgpt/service/common/string/jieba/index';
import { deleteDatasetDataVector } from '@fastgpt/service/common/vectorDB/controller';
import { pushCollectionUpdateJob } from '@fastgpt/service/core/dataset/collection/mq';
import {
  type DatasetDataIndexItemType,
  type DatasetDataItemType
} from '@fastgpt/global/core/dataset/type';
import { getEmbeddingModel } from '@fastgpt/service/core/ai/model';
import { mongoSessionRun } from '@fastgpt/service/common/mongo/sessionRun';
import { type AnyBulkWriteOperation, type ClientSession, Types } from '@fastgpt/service/common/mongo';
import { MongoDatasetDataText } from '@fastgpt/service/core/dataset/data/dataTextSchema';
import { DatasetDataIndexTypeEnum } from '@fastgpt/global/core/dataset/data/constants';
import { countPromptTokens } from '@fastgpt/service/common/string/tiktoken';
import { isS3ObjectKey } from '@fastgpt/service/common/s3/utils';
import { text2Chunks } from '@fastgpt/service/worker/function';
import { getS3DatasetSource } from '@fastgpt/service/common/s3/sources/dataset';
import { removeS3TTL } from '@fastgpt/service/common/s3/utils';
import { addLog } from '@fastgpt/service/common/system/log';
import type { DatasetDataTextSchemaType } from '@fastgpt/global/core/dataset/type';

const formatIndexes = async ({
  indexes = [],
  q,
  a = '',
  indexSize,
  maxIndexSize,
  indexPrefix
}: {
  indexes?: (Omit<DatasetDataIndexItemType, 'dataId'> & { dataId?: string })[];
  q: string;
  a?: string;
  indexSize: number;
  maxIndexSize: number;
  indexPrefix?: string;
}): Promise<
  {
    type: `${DatasetDataIndexTypeEnum}`;
    text: string;
    dataId?: string;
  }[]
> => {
  const formatText = (text: string) => {
    if (indexPrefix && !text.startsWith(indexPrefix)) {
      return `${indexPrefix}\n${text}`;
    }
    return text;
  };
  /* get dataset data default index */
  const getDefaultIndex = async ({
    q = '',
    a,
    indexSize
  }: {
    q?: string;
    a?: string;
    indexSize: number;
  }) => {
    const qChunks = (
      await text2Chunks({
        text: q,
        chunkSize: indexSize,
        maxSize: maxIndexSize
      })
    ).chunks;
    const aChunks = a
      ? (await text2Chunks({ text: a, chunkSize: indexSize, maxSize: maxIndexSize })).chunks
      : [];

    return [
      ...qChunks.map((text) => ({
        text: formatText(text),
        type: DatasetDataIndexTypeEnum.default
      })),
      ...aChunks.map((text) => ({
        text: formatText(text),
        type: DatasetDataIndexTypeEnum.default
      }))
    ];
  };

  // If index not type, set it to custom
  indexes = indexes.map((item) => ({
    text: typeof item.text === 'string' ? item.text : String(item.text),
    type: item.type || DatasetDataIndexTypeEnum.custom,
    dataId: item.dataId
  }));

  // Recompute default indexes, Merge ids of the same index, reduce the number of rebuilds
  const defaultIndexes = await getDefaultIndex({ q, a, indexSize });

  const concatDefaultIndexes = defaultIndexes.map((item) => {
    const oldIndex = indexes!.find((index) => index.text === item.text);
    if (oldIndex) {
      return {
        type: DatasetDataIndexTypeEnum.default,
        text: item.text,
        dataId: oldIndex.dataId
      };
    } else {
      return item;
    }
  });

  // 闁稿繑婀圭划顒傛閵忕姷绌垮☉鎾崇Х閸忔ɑ绋夋惔銊у笡閻犱降鍊楅崒銊ヮ嚕閺囩姵绁查柛姘焿缁辨繃绋夐弬鍓х憹闁煎啿鈧喎娈扮€规瓕椴稿﹢渚€鏌屽鍜佹Щ
  indexes = indexes.filter(
    (item, index, self) =>
      item.type !== DatasetDataIndexTypeEnum.default &&
      !concatDefaultIndexes.find((t) => t.text === item.text) &&
      index === self.findIndex((t) => t.text === item.text)
  );
  indexes.push(...concatDefaultIndexes);

  const chekcIndexes = (
    await Promise.all(
      indexes.map(async (item) => {
        if (item.type === DatasetDataIndexTypeEnum.default) {
          return item;
        }

        // If oversize tokens, split it
        const tokens = await countPromptTokens(item.text);
        if (tokens > maxIndexSize) {
          const splitText = (
            await text2Chunks({
              text: item.text,
              chunkSize: indexSize,
              maxSize: maxIndexSize
            })
          ).chunks;
          return splitText.map((text) => ({
            text,
            type: item.type
          }));
        }

        return item;
      })
    )
  )
    .flat()
    .filter((item) => !!item.text.trim());

  // Add prefix
  const prefixIndexes = indexPrefix
    ? chekcIndexes.map((index) => {
        if (index.type === DatasetDataIndexTypeEnum.custom) return index;
        return {
          ...index,
          text: formatText(index.text)
        };
      })
    : chekcIndexes;

  return prefixIndexes;
};

const getDatasetDataTextToken = ({ q, a = '' }: { q: string; a?: string }) =>
  jiebaSplit({ text: `${q}\n${a}`.trim() });

const getDatasetDataTextUpsertOperation = async ({
  teamId,
  datasetId,
  collectionId,
  dataId,
  q,
  a
}: {
  teamId: string;
  datasetId: string;
  collectionId: string;
  dataId: string;
  q: string;
  a?: string;
}): Promise<AnyBulkWriteOperation<DatasetDataTextSchemaType>> => ({
  updateOne: {
    filter: {
      dataId
    },
    update: {
      $set: {
        teamId,
        datasetId,
        collectionId,
        dataId,
        fullTextToken: await getDatasetDataTextToken({ q, a })
      }
    },
    upsert: true
  }
});

export const upsertDatasetDataText = async ({
  session,
  ...props
}: {
  teamId: string;
  datasetId: string;
  collectionId: string;
  dataId: string;
  q: string;
  a?: string;
  session?: ClientSession;
}) => {
  const operation = await getDatasetDataTextUpsertOperation(props);

  return MongoDatasetDataText.bulkWrite([operation], {
    session,
    ordered: true
  });
};

export const rebuildDatasetFullTextIndex = async ({
  teamId,
  datasetId,
  batchSize = 200
}: {
  teamId: string;
  datasetId: string;
  batchSize?: number;
}) => {
  let total = 0;
  let lastId: string | undefined;

  addLog.info('[Dataset FullText] Start rebuild', {
    teamId,
    datasetId,
    batchSize
  });

  while (true) {
    const dataList = await MongoDatasetData.find(
      {
        teamId,
        datasetId,
        ...(lastId
          ? {
              _id: {
                $gt: new Types.ObjectId(lastId)
              }
            }
          : {})
      },
      '_id teamId datasetId collectionId q a'
    )
      .sort({
        _id: 1
      })
      .limit(batchSize)
      .lean();

    if (dataList.length === 0) {
      break;
    }

    const operations = await Promise.all(
      dataList.map((item) =>
        getDatasetDataTextUpsertOperation({
          teamId: String(item.teamId),
          datasetId: String(item.datasetId),
          collectionId: String(item.collectionId),
          dataId: String(item._id),
          q: item.q,
          a: item.a
        })
      )
    );

    await MongoDatasetDataText.bulkWrite(operations, {
      ordered: false
    });

    total += dataList.length;
    lastId = String(dataList[dataList.length - 1]._id);
  }

  while (true) {
    const orphanIds = await MongoDatasetDataText.aggregate<{ _id: string }>([
      {
        $match: {
          teamId: new Types.ObjectId(teamId),
          datasetId: new Types.ObjectId(datasetId)
        }
      },
      {
        $lookup: {
          from: MongoDatasetData.collection.name,
          localField: 'dataId',
          foreignField: '_id',
          as: 'data'
        }
      },
      {
        $match: {
          data: {
            $size: 0
          }
        }
      },
      {
        $limit: batchSize
      },
      {
        $project: {
          _id: 1
        }
      }
    ]);

    if (orphanIds.length === 0) {
      break;
    }

    await MongoDatasetDataText.deleteMany({
      _id: {
        $in: orphanIds.map((item) => item._id)
      }
    });
  }

  addLog.info('[Dataset FullText] Finish rebuild', {
    teamId,
    datasetId,
    total
  });

  return {
    total
  };
};

/* insert data.
 * 1. create data id
 * 2. insert pg
 * 3. create mongo data
 */
export async function insertData2Dataset({
  teamId,
  tmbId,
  datasetId,
  collectionId,
  q,
  a,
  imageId,
  chunkIndex = 0,
  indexSize = 512,
  indexes,
  indexPrefix,
  embeddingModel,
  imageDescMap,
  session
}: CreateDatasetDataProps & {
  embeddingModel: string;
  indexSize?: number;
  imageDescMap?: Record<string, string>;
  session?: ClientSession;
}) {
  if (!q || !datasetId || !collectionId || !embeddingModel) {
    return Promise.reject('q, datasetId, collectionId, embeddingModel is required');
  }
  if (String(teamId) === String(tmbId)) {
    return Promise.reject("teamId and tmbId can't be the same");
  }

  const embModel = getEmbeddingModel(embeddingModel);
  indexSize = Math.min(embModel.maxToken, indexSize);

  // 1. Get vector indexes and insert
  // Empty indexes check, if empty, create default index
  const newIndexes = await formatIndexes({
    indexes,
    q,
    a,
    indexSize,
    maxIndexSize: embModel.maxToken,
    indexPrefix
  });

  // insert to vector store
  const { tokens, insertIds } = await insertDatasetDataVector({
    inputs: newIndexes.map((item) => item.text),
    model: embModel,
    teamId,
    datasetId,
    collectionId
  });
  const results = newIndexes.map((item, index) => ({
    ...item,
    dataId: insertIds[index]
  }));

  const createMongoData = async (session: ClientSession) => {
    const [{ _id }] = await MongoDatasetData.create(
      [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q,
          a,
          imageId,
          imageDescMap,
          chunkIndex,
          indexes: results
        }
      ],
      { session, ordered: true }
    );

    await upsertDatasetDataText({
      teamId: String(teamId),
      datasetId: String(datasetId),
      collectionId: String(collectionId),
      dataId: String(_id),
      q,
      a,
      session
    });

    return _id;
  };

  const _id = session ? await createMongoData(session) : await mongoSessionRun(createMongoData);

  // 闁告瑯浜炰簺闂傚嫨鍊曞ù姗€鎮ч崶銊︽闁硅鍣ｅ▔锕傛儍閸曨偅绂堥柣妤€娲ㄥ▓?TTL
  if (isS3ObjectKey(imageId, 'dataset')) {
    await removeS3TTL({ key: imageId, bucketName: 'private', session });
  }

  // Trigger collection update (async, with 5s delay and debounce)
  pushCollectionUpdateJob({
    collectionId: String(collectionId),
    datasetId: String(datasetId),
    teamId: String(teamId)
  });

  return {
    insertId: _id,
    tokens
  };
}

/**
 * Update data(indexes overwrite)
 * 1. compare indexes
 * 2. insert new pg data
 * session run:
 *  3. update mongo data(session run)
 *  4. delete old pg data
 */
export async function updateData2Dataset({
  dataId,
  q = '',
  a,
  indexes,
  model,
  indexSize = 512,
  indexPrefix
}: UpdateDatasetDataProps & { model: string; indexSize?: number }) {
  if (!Array.isArray(indexes)) {
    return Promise.reject('indexes is required');
  }

  // 1. Get mongo data
  const mongoData = await MongoDatasetData.findById(dataId);
  if (!mongoData) return Promise.reject('core.dataset.error.Data not found');

  // 2. Compute indexes
  const formatIndexesResult = await formatIndexes({
    indexes,
    q,
    a,
    indexSize,
    maxIndexSize: getEmbeddingModel(model).maxToken,
    indexPrefix
  });

  // 3. Patch indexes, create, update, delete
  const patchResult: PatchIndexesProps[] = [];
  // find database indexes in new Indexes, if have not,  delete it
  for (const item of mongoData.indexes) {
    const index = formatIndexesResult.find((index) => index.dataId === item.dataId);
    if (!index) {
      patchResult.push({
        type: 'delete',
        index: item
      });
    }
  }
  for (const item of formatIndexesResult) {
    if (!item.dataId) {
      patchResult.push({
        type: 'create',
        index: item
      });
    } else {
      const index = mongoData.indexes.find((index) => index.dataId === item.dataId);
      if (!index) continue;

      // Not change
      if (index.text === item.text) {
        patchResult.push({
          type: 'unChange',
          index: {
            ...item,
            dataId: index.dataId
          }
        });
      } else {
        // index Update
        patchResult.push({
          type: 'update',
          index: {
            ...item,
            dataId: index.dataId
          }
        });
      }
    }
  }

  const deleteVectorIdList = patchResult
    .filter((item) => item.type === 'delete' || item.type === 'update')
    .map((item) => item.index.dataId)
    .filter(Boolean) as string[];

  // 4. Update mongo updateTime(濞撴艾銇樼花顒勬嚇韫囨梹娈堕柟璇″枟椤ュ懘寮婚妷銉︾彜閻犲洤妫楅崺?
  const updateTime = mongoData.updateTime;
  mongoData.updateTime = new Date();
  await mongoData.save();

  // 5. insert vector

  const insertItems = patchResult.filter(
    (item) => item.type === 'create' || item.type === 'update'
  );
  const tokens = await (async () => {
    if (insertItems.length > 0) {
      // Batch insert vectors
      const result = await insertDatasetDataVector({
        inputs: insertItems.map((item) => item.index.text),
        model: getEmbeddingModel(model),
        teamId: mongoData.teamId,
        datasetId: mongoData.datasetId,
        collectionId: mongoData.collectionId
      });

      // Update dataIds for the items
      insertItems.forEach((item, index) => {
        item.index.dataId = result.insertIds[index];
      });

      return result.tokens;
    }
    return 0;
  })();

  const newIndexes = patchResult
    .filter((item) => item.type !== 'delete')
    .map((item) => item.index) as DatasetDataIndexItemType[];

  // 6. update mongo data
  await mongoSessionRun(async (session) => {
    // Update history
    mongoData.history =
      q !== mongoData.q || a !== mongoData.a
        ? [
            {
              q: mongoData.q,
              a: mongoData.a,
              updateTime: updateTime
            },
            ...(mongoData.history?.slice(0, 9) || [])
          ]
        : mongoData.history;
    mongoData.q = q || mongoData.q;
    mongoData.a = a ?? mongoData.a;
    mongoData.indexes = newIndexes;
    await mongoData.save({ session });

    // update mongo data text
    await upsertDatasetDataText({
      teamId: String(mongoData.teamId),
      datasetId: String(mongoData.datasetId),
      collectionId: String(mongoData.collectionId),
      dataId: String(mongoData._id),
      q: mongoData.q,
      a: mongoData.a,
      session
    });

    // Delete vector
    if (deleteVectorIdList.length > 0) {
      await deleteDatasetDataVector({
        teamId: mongoData.teamId,
        idList: deleteVectorIdList
      });
    }
  });

  // Trigger collection update (async, with 5s delay and debounce)
  pushCollectionUpdateJob({
    collectionId: String(mongoData.collectionId),
    datasetId: String(mongoData.datasetId),
    teamId: String(mongoData.teamId)
  });

  return {
    tokens
  };
}

export const deleteDatasetData = async (data: DatasetDataItemType) => {
  await mongoSessionRun(async (session) => {
    if (data.imageId && !isS3ObjectKey(data.imageId, 'dataset')) {
      return Promise.reject('Invalid dataset image key');
    }

    // 1. Delete MongoDB data
    await MongoDatasetData.deleteOne({ _id: data.id }, { session });
    await MongoDatasetDataText.deleteMany({ dataId: data.id }, { session });

    if (data.imageId) {
      await getS3DatasetSource().deleteDatasetFileByKey(data.imageId);
    }

    // 2. Delete vector data
    await deleteDatasetDataVector({
      teamId: data.teamId,
      idList: data.indexes.map((item) => item.dataId)
    });
  });

  // Trigger collection update (async, with 5s delay and debounce)
  pushCollectionUpdateJob({
    collectionId: String(data.collectionId),
    datasetId: String(data.datasetId),
    teamId: String(data.teamId)
  });
};