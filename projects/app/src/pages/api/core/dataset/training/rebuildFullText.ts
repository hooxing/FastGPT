import { NextAPI } from '@/service/middleware/entry';
import { rebuildDatasetFullTextIndex } from '@/service/core/dataset/data/controller';
import { addLog } from '@fastgpt/service/common/system/log';
import { authDataset } from '@fastgpt/service/support/permission/dataset/auth';
import { OwnerPermissionVal } from '@fastgpt/global/support/permission/constant';
import { type ApiRequestProps } from '@fastgpt/service/type/next';

export type rebuildFullTextBody = {
  datasetId: string;
};

export type Response = {};

async function handler(req: ApiRequestProps<rebuildFullTextBody>): Promise<Response> {
  const { datasetId } = req.body;

  const { teamId } = await authDataset({
    req,
    authToken: true,
    authApiKey: true,
    datasetId,
    per: OwnerPermissionVal
  });

  void rebuildDatasetFullTextIndex({
    teamId,
    datasetId
  }).catch((error) => {
    addLog.error('[Dataset FullText] Rebuild failed', {
      teamId,
      datasetId,
      error
    });
  });

  return {};
}

export default NextAPI(handler);