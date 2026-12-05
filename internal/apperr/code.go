package apperr

import (
	"net/http"
	"strconv"
)

type Code int

const (
	Success Code = 2000000

	InvalidPathVariable              Code = 4000001
	MissingRequestParam              Code = 4000002
	IsMaleRequired                   Code = 4000003
	EmailRequired                    Code = 4000004
	InvalidEmailFormat               Code = 4000005
	PhoneNumberRequired              Code = 4000006
	InvalidPhoneNumberFormat         Code = 4000007
	ImageURLTooLong                  Code = 4000008
	IDRequired                       Code = 4000009
	InvalidParameters                Code = 4000010
	WorkflowTenantCodeRequired       Code = 4000011
	WorkflowNameRequired             Code = 4000012
	WorkflowNameTooLong              Code = 4000013
	WorkflowVersionRequired          Code = 4000014
	WorkflowVersionInvalid           Code = 4000015
	WorkflowStatusInvalid            Code = 4000016
	WorkflowDefinitionRequired       Code = 4000017
	WorkflowAlreadyExists            Code = 4000018
	WorkflowDefinitionInvalid        Code = 4000019
	WorkflowStartNodeRequired        Code = 4000020
	WorkflowNodesRequired            Code = 4000021
	WorkflowEdgesRequired            Code = 4000022
	WorkflowNodeIDRequired           Code = 4000023
	WorkflowNodeTypeRequired         Code = 4000024
	WorkflowEdgeFromRequired         Code = 4000025
	WorkflowEdgeToRequired           Code = 4000026
	SessionNotInProgress             Code = 4000027
	SessionNodeNotActive             Code = 4000028
	StatusRequired                   Code = 4000029
	StatusInvalid                    Code = 4000030
	SessionInvalidChannel            Code = 4000031
	WorkflowCannotEditDeprecated     Code = 4000033
	WorkflowCannotChangeStatusDeprec Code = 4000034
	WorkflowInvalidStatusTransition  Code = 4000035
	FileRequired                     Code = 4000036
	FileTooLarge                     Code = 4000037
	FileNotAnImage                   Code = 4000038
	FileNumberTooMuch                Code = 4000039
	SessionNodeIDRequired            Code = 4000040
	WorkflowNotActive                Code = 4000041
	InputValidationFailed            Code = 4000042
	ImageUploadFailed                Code = 4000043
	ProductCodeInvalid               Code = 4000044
	ProductNameInvalid               Code = 4000045
	ProductPriceInvalid              Code = 4000046
	ProductStockInvalid              Code = 4000047
	PurchaseQuantityInvalid          Code = 4000048
	ProductVersionRequired           Code = 4000049
	ProductOutOfStock                Code = 4000050
	InputDataRequired                Code = 4000051

	Unauthorized           Code = 4010001
	Forbidden              Code = 4030001
	NotFound               Code = 4040001
	LimitConfigNotFound    Code = 4040002
	TransactionNotFound    Code = 4040003
	WorkflowNotFound       Code = 4040004
	SessionNotFound        Code = 4040005
	ProductNotFound        Code = 4040006
	MethodNotAllowed       Code = 4050001
	ResourceLocked         Code = 4090001
	SessionStepInProgress  Code = 4090002
	ConcurrentModification Code = 4090003
	ProductAlreadyExists   Code = 4090004
	TooManyRequests        Code = 4290001

	InternalServerError                Code = 5000001
	WorkflowDefinitionSerializeFailed  Code = 5000002
	WorkflowDefinitionDeserializeFaile Code = 5000003
	WorkflowParallelJoinConfigInvalid  Code = 5000004
	WorkflowNoMatchingEdge             Code = 5000005
	WorkflowNoViableFallback           Code = 5000006
	RequestAttrTypeMismatch            Code = 5000007
	ObjectStorageUploadFailed          Code = 5000008
	ExternalServiceError               Code = 5020001
	HTTPConnectionError                Code = 5030001
)

func (c Code) HTTPStatus() int {
	status := int(c) / 10000
	if http.StatusText(status) == "" {
		return http.StatusBadRequest
	}
	return status
}

var names = map[Code]string{
	Success:                            "SUCCESS",
	InvalidPathVariable:                "INVALID_PATH_VARIABLE",
	MissingRequestParam:                "MISSING_REQUEST_PARAM",
	IsMaleRequired:                     "IS_MALE_REQUIRED",
	EmailRequired:                      "EMAIL_REQUIRED",
	InvalidEmailFormat:                 "INVALID_EMAIL_FORMAT",
	PhoneNumberRequired:                "PHONE_NUMBER_REQUIRED",
	InvalidPhoneNumberFormat:           "INVALID_PHONE_NUMBER_FORMAT",
	ImageURLTooLong:                    "IMAGE_URL_TOO_LONG",
	IDRequired:                         "ID_REQUIRED",
	InvalidParameters:                  "INVALID_PARAMETERS",
	WorkflowTenantCodeRequired:         "WORKFLOW_TENANT_CODE_REQUIRED",
	WorkflowNameRequired:               "WORKFLOW_NAME_REQUIRED",
	WorkflowNameTooLong:                "WORKFLOW_NAME_TOO_LONG",
	WorkflowVersionRequired:            "WORKFLOW_VERSION_REQUIRED",
	WorkflowVersionInvalid:             "WORKFLOW_VERSION_INVALID",
	WorkflowStatusInvalid:              "WORKFLOW_STATUS_INVALID",
	WorkflowDefinitionRequired:         "WORKFLOW_DEFINITION_REQUIRED",
	WorkflowAlreadyExists:              "WORKFLOW_ALREADY_EXISTS",
	WorkflowDefinitionInvalid:          "WORKFLOW_DEFINITION_INVALID",
	WorkflowStartNodeRequired:          "WORKFLOW_START_NODE_REQUIRED",
	WorkflowNodesRequired:              "WORKFLOW_NODES_REQUIRED",
	WorkflowEdgesRequired:              "WORKFLOW_EDGES_REQUIRED",
	WorkflowNodeIDRequired:             "WORKFLOW_NODE_ID_REQUIRED",
	WorkflowNodeTypeRequired:           "WORKFLOW_NODE_TYPE_REQUIRED",
	WorkflowEdgeFromRequired:           "WORKFLOW_EDGE_FROM_REQUIRED",
	WorkflowEdgeToRequired:             "WORKFLOW_EDGE_TO_REQUIRED",
	SessionNotInProgress:               "SESSION_NOT_IN_PROGRESS",
	SessionNodeNotActive:               "SESSION_NODE_NOT_ACTIVE",
	StatusRequired:                     "STATUS_REQUIRED",
	StatusInvalid:                      "STATUS_INVALID",
	SessionInvalidChannel:              "SESSION_INVALID_CHANNEL",
	WorkflowCannotEditDeprecated:       "WORKFLOW_CANNOT_EDIT_DEPRECATED",
	WorkflowCannotChangeStatusDeprec:   "WORKFLOW_CANNOT_CHANGE_STATUS_DEPRECATED",
	WorkflowInvalidStatusTransition:    "WORKFLOW_INVALID_STATUS_TRANSITION",
	FileRequired:                       "FILE_REQUIRED",
	FileTooLarge:                       "FILE_TOO_LARGE",
	FileNotAnImage:                     "FILE_NOT_AN_IMAGE",
	FileNumberTooMuch:                  "FILE_NUMBER_TOO_MUCH",
	SessionNodeIDRequired:              "SESSION_NODE_ID_REQUIRED",
	WorkflowNotActive:                  "WORKFLOW_NOT_ACTIVE",
	InputValidationFailed:              "INPUT_VALIDATION_FAILED",
	ImageUploadFailed:                  "IMAGE_UPLOAD_FAILED",
	ProductCodeInvalid:                 "PRODUCT_CODE_INVALID",
	ProductNameInvalid:                 "PRODUCT_NAME_INVALID",
	ProductPriceInvalid:                "PRODUCT_PRICE_INVALID",
	ProductStockInvalid:                "PRODUCT_STOCK_INVALID",
	PurchaseQuantityInvalid:            "PURCHASE_QUANTITY_INVALID",
	ProductVersionRequired:             "PRODUCT_VERSION_REQUIRED",
	ProductOutOfStock:                  "PRODUCT_OUT_OF_STOCK",
	InputDataRequired:                  "INPUT_DATA_REQUIRED",
	Unauthorized:                       "UNAUTHORIZED",
	Forbidden:                          "FORBIDDEN",
	NotFound:                           "NOT_FOUND",
	LimitConfigNotFound:                "LIMIT_CONFIG_NOT_FOUND",
	TransactionNotFound:                "TRANSACTION_NOT_FOUND",
	WorkflowNotFound:                   "WORKFLOW_NOT_FOUND",
	SessionNotFound:                    "SESSION_NOT_FOUND",
	ProductNotFound:                    "PRODUCT_NOT_FOUND",
	MethodNotAllowed:                   "METHOD_NOT_ALLOWED",
	ResourceLocked:                     "RESOURCE_LOCKED",
	SessionStepInProgress:              "SESSION_STEP_IN_PROGRESS",
	ConcurrentModification:             "CONCURRENT_MODIFICATION",
	ProductAlreadyExists:               "PRODUCT_ALREADY_EXISTS",
	TooManyRequests:                    "TOO_MANY_REQUESTS",
	InternalServerError:                "INTERNAL_SERVER_ERROR",
	WorkflowDefinitionSerializeFailed:  "WORKFLOW_DEFINITION_SERIALIZE_FAILED",
	WorkflowDefinitionDeserializeFaile: "WORKFLOW_DEFINITION_DESERIALIZE_FAILED",
	WorkflowParallelJoinConfigInvalid:  "WORKFLOW_PARALLEL_JOIN_CONFIG_INVALID",
	WorkflowNoMatchingEdge:             "WORKFLOW_NO_MATCHING_EDGE",
	WorkflowNoViableFallback:           "WORKFLOW_NO_VIABLE_FALLBACK",
	RequestAttrTypeMismatch:            "REQUEST_ATTR_TYPE_MISMATCH",
	ObjectStorageUploadFailed:          "OBJECT_STORAGE_UPLOAD_FAILED",
	ExternalServiceError:               "EXTERNAL_SERVICE_ERROR",
	HTTPConnectionError:                "HTTP_CONNECTION_ERROR",
}

func (c Code) Name() string {
	if n, ok := names[c]; ok {
		return n
	}
	return strconv.Itoa(int(c))
}
