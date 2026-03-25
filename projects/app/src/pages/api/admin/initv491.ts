import { NextAPI } from '@/service/middleware/entry';
import { authCert } from '@fastgpt/service/support/permission/auth/common';
import { type NextApiRequest, type NextApiResponse } from 'next';
import { MongoDatasetData } from '@fastgpt/service/core/dataset/data/schema';
import { jiebaSplit } from '@fastgpt/service/common/string/jieba';
import { getLogger } from '@fastgpt/service/common/logger';
import { delay } from '@fastgpt/global/common/system/utils';
import { MongoDatasetDataText } from '@fastgpt/service/core/dataset/data/dataTextSchema';
import { mongoSessionRun } from '@fastgpt/service/common/mongo/sessionRun';
import { type DatasetDataTextSchemaType } from '@fastgpt/global/core/dataset/type';
import type { AnyBulkWriteOperation } from '@fastgpt/service/common/mongo';
const logger = getLogger(['initv491']);

const updateData = async () => {
  let success = 0;

  while (true) {
    try {
      const time = Date.now();
      const data = await MongoDatasetData.find({
        initJieba: { $exists: false },
        updateTime: { $lte: time } // 鍙渶瑕佸彇鏃х殑鏁版嵁
      })
        .limit(1000)
        .lean();
      if (data.length === 0) {
        logger.info('鏇存柊鍒嗚瘝瀹屾垚');
        break;
      }

      const dataTextOps: AnyBulkWriteOperation<DatasetDataTextSchemaType>[] = [];
      const datasetDataIds: string[] = [];

      // 鍏堣繘琛屽垎璇嶅鐞?
      for await (const item of data) {
        const text = `${item.q} ${item.a}`.trim();
        try {
          const tokens = await jiebaSplit({ text });
          dataTextOps.push({
            updateOne: {
              filter: { dataId: item._id },
              update: {
                $set: {
                  teamId: item.teamId,
                  datasetId: item.datasetId,
                  collectionId: item.collectionId,
                  dataId: item._id,
                  fullTextToken: tokens
                }
              },
              upsert: true
            }
          });
          datasetDataIds.push(item._id);
        } catch (error) {
          logger.error(`鍒嗚瘝澶勭悊閿欒: ${item._id}`, { error });
        }
      }

      await mongoSessionRun(async (session) => {
        if (dataTextOps.length > 0) {
          await MongoDatasetDataText.bulkWrite(dataTextOps, { session, ordered: true });
        }
        if (datasetDataIds.length > 0) {
          await MongoDatasetData.updateMany(
            { _id: { $in: datasetDataIds } },
            { $set: { initJieba: true } },
            {
              session
            }
          );
        }
      });

      success += dataTextOps.length;
      logger.info(`鎴愬姛 ${success}`);
    } catch (error) {
      logger.error('鏇存柊鎵€鏈夋棫鐨?jieba 鍒嗚瘝澶辫触', { error });
      await delay(1000);
    }
  }
};

async function handler(req: NextApiRequest, _res: NextApiResponse) {
  await authCert({ req, authRoot: true });

  logger.info('鏇存柊鎵€鏈夋棫鐨?jieba 鍒嗚瘝');
  updateData();
  return { success: true };
}

export default NextAPI(handler);
