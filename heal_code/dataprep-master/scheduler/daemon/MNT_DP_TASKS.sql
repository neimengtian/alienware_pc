/*
Navicat MySQL Data Transfer

Source Server         : 192.168.1.182_3306
Source Server Version : 50718
Source Host           : 192.168.1.182:3308
Source Database       : monitor

Target Server Type    : MYSQL
Target Server Version : 50718
File Encoding         : 65001

Date: 2019-04-30 17:30:12
*/

SET FOREIGN_KEY_CHECKS=0;

-- ----------------------------
-- Table structure for `MNT_DP_TASKS`
-- ----------------------------
DROP TABLE IF EXISTS `MNT_DP_TASKS`;
CREATE TABLE `MNT_DP_TASKS` (
  `ID` int(11) NOT NULL AUTO_INCREMENT,
  `COMMAND_TYPE` varchar(255) DEFAULT NULL COMMENT '代码类型\\python\\luigi',
  `DATE_TYPE` varchar(255) DEFAULT NULL COMMENT '日期类型\\day\\month',
  `MODULE_NAME` varchar(255) DEFAULT NULL COMMENT '任务模块\\eg.DP_DANYU_OP',
  `CODE_NAME` varchar(255) DEFAULT NULL COMMENT '代码名字\\eg.dp_ass_op',
  `CODE_MODULE` varchar(255) DEFAULT NULL COMMENT '代码模块\\eg.InsertToEs',
  `STATUS` int(11) DEFAULT '0' COMMENT '状态\\n0:禁用\\n1:启用',
  `CREATE_TIME` datetime DEFAULT NULL,
  `UPDATE_TIME` datetime DEFAULT NULL,
  PRIMARY KEY (`ID`)
) ENGINE=InnoDB AUTO_INCREMENT=9 DEFAULT CHARSET=utf8 COMMENT='DP任务配置表';

-- ----------------------------
-- Records of MNT_DP_TASKS
-- ----------------------------
INSERT INTO `MNT_DP_TASKS` VALUES ('1', 'luigi', 'day', 'DP_DANYU_APPLY', 'dp_ass_dept_apply', 'InsertToEs', '1', null, null);
INSERT INTO `MNT_DP_TASKS` VALUES ('2', 'luigi', 'day', 'DP_DANYU_SEND', 'dp_ass_dept_send', 'InsertToEs', '1', null, null);
INSERT INTO `MNT_DP_TASKS` VALUES ('3', 'python', 'day', 'DP_DATA_TREND', 'dp_data_trend', null, '1', null, null);
INSERT INTO `MNT_DP_TASKS` VALUES ('4', 'luigi', 'day', 'DP_DANYU_OP', 'dp_ass_op', 'InsertOpinfo,InsertPatient,InsertDoctor,InsertAfterHb', '1', null, null);
INSERT INTO `MNT_DP_TASKS` VALUES ('5', 'luigi', 'day', 'DP_DANQIAO', 'dp_ai', 'InsertToEs', '1', null, null);
INSERT INTO `MNT_DP_TASKS` VALUES ('6', 'luigi', 'day', 'DP_DANZHI_CASE', 'dp_danzhi_bingli', 'BaseinfoToEs,ApplyToEs,SendToEs,TransToEs,InhosToEs,OuthosToEs,OpinfoToEs,FleshToEs,CoagulationToEs,MarkToEs,UriRoutineToEs,BldTypeToEs,AntScrToEs,DirAntToEs,BcmToEs,BldRoutineToEs', '1', null, null);
INSERT INTO `MNT_DP_TASKS` VALUES ('7', 'python', 'day', 'DP_CLEAN', 'simhos-rowtoline-increase', null, '1', null, null);
INSERT INTO `MNT_DP_TASKS` VALUES ('8', 'luigi', 'day', 'DP_DANZHI_135', 'danzhi_op', 'InsertToEs', '1', null, null);
