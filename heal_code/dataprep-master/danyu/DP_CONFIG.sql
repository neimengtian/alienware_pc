/*
Navicat MySQL Data Transfer

Source Server         : 192.168.1.182
Source Server Version : 50718
Source Host           : 192.168.1.182:3306
Source Database       : persistence

Target Server Type    : MYSQL
Target Server Version : 50718
File Encoding         : 65001

Date: 2019-05-10 19:15:44
*/

SET FOREIGN_KEY_CHECKS=0;

-- ----------------------------
-- Table structure for DP_CONFIG
-- ----------------------------
DROP TABLE IF EXISTS `DP_CONFIG`;
CREATE TABLE `DP_CONFIG` (
  `ID` int(11) NOT NULL AUTO_INCREMENT,
  `TYPE_NAME` varchar(255) DEFAULT NULL,
  `TAG` float(11,0) DEFAULT NULL,
  `NOTE` varchar(255) DEFAULT NULL,
  `TASK` varchar(255) DEFAULT NULL,
  PRIMARY KEY (`ID`)
) ENGINE=InnoDB AUTO_INCREMENT=7 DEFAULT CHARSET=utf8;

-- ----------------------------
-- Records of DP_CONFIG
-- ----------------------------
INSERT INTO `DP_CONFIG` VALUES ('1', 'DURING_OP_START', '4', '手术期间的开始时间，基于手术时间往前推N小时，例如前4小时，则添为4', 'DEPT_TRANS,OP');
INSERT INTO `DP_CONFIG` VALUES ('2', 'DURING_OP_END_1', '20', '手术期间的结束时间，基于手术时间往后推N小时，例如后20小时，则添为20', 'DEPT_TRANS,OP');
INSERT INTO `DP_CONFIG` VALUES ('3', 'DURING_OP_END_2', '0', '手术期间的结束时间，基于手术结束时间往后推N小时，例如后0小时，则添为0', 'DEPT_TRANS,OP');
INSERT INTO `DP_CONFIG` VALUES ('4', 'DURING_OP_END_CHOOSE', '1', '值为1 or 2 。1：代表使用DURING_OP_END_1配置的时间。2：代表使用DURING_OP_END_2配置的时间', 'DEPT_TRANS,OP');
INSERT INTO `DP_CONFIG` VALUES ('5', 'TRANS_AS_OP', '0', '值为0 or 1 or 2。 0:代表两次都算。1：代表算在前一次手术。2：代表算在后一次手术。配置由来： 因为手术期间可能是向两边扩的概念，所以可能会有一次输血对应到了2次手术，这里设定该次输血算为哪次手术', 'DEPT_TRANS,OP');
INSERT INTO `DP_CONFIG` VALUES ('6', 'BE_OP_START', '360', '术前开始时间，基于手术时间往前推N小时。默认往前推15天，即360小时，则添为360', 'OP');
