-- CreateTable
CREATE TABLE "AnalyticsMessage" (
    "messageId" TEXT NOT NULL,
    "roomId" TEXT NOT NULL,
    "senderId" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "AnalyticsMessage_pkey" PRIMARY KEY ("messageId")
);

-- CreateTable
CREATE TABLE "ReadState" (
    "roomId" TEXT NOT NULL,
    "userId" TEXT NOT NULL,
    "lastReadMessageId" TEXT NOT NULL,
    "lastReadMessageCreatedAt" TIMESTAMP(3) NOT NULL,
    "readAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "ReadState_pkey" PRIMARY KEY ("roomId","userId")
);

-- CreateIndex
CREATE INDEX "AnalyticsMessage_roomId_createdAt_messageId_idx" ON "AnalyticsMessage"("roomId", "createdAt", "messageId");
