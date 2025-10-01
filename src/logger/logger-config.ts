// src/logger/logger-config.ts - Alternative solution using Proxy pattern

import {
  LoggerConfigBuilder,  
  CommonModules,
  CommonLoggerConfig,
  createModuleLogger,
} from "@dqcai/logger";

const MongoModules = {
  ...CommonModules,
  DATABASE_MANAGER: "DatabaseManager",
  DATABASE_FACTORY: "DatabaseFactory",
  UNIVERSAL_DAO: "UniversalDAO",
  BASE_SERVICE: "BaseService",
};

const config = new LoggerConfigBuilder()
  .setEnabled(true)
  .setDefaultLevel("warn")
  .build();
// cập nhập cấu hình trong dự án này
CommonLoggerConfig.updateConfiguration(config);
// nếu nhúng vào các dự án khác thì cập nhập cấu hình mới là được
// gọi chung instance 
export { createModuleLogger, MongoModules };
